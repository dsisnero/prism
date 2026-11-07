require "set"

module Prism
  # Hash join, following Polars' model:
  #
  # - the **right** side is the build side: its keys become a hash table;
  # - **null keys never match** unless `nulls_equal` is true (SQL semantics);
  # - the right **key** column is **coalesced** away for inner, left and right
  #   joins, and kept apart for `full` unless `coalesce: true` — whatever the two
  #   keys are called (`left_on`/`right_on` may differ), so a right column that
  #   only shares a name with a left key is a payload and is suffixed, not
  #   dropped;
  # - **key dtypes may differ** when a lossless numeric common dtype exists
  #   (`Int32` against `Int64` matches as `Int64`); the output keeps the left
  #   key's dtype, so a coalesced `right`/`full` join requires the right key to
  #   fit it, and pairs with no lossless common dtype are refused with the
  #   advice to cast;
  # - `semi`/`anti` are membership filters that emit left rows and left columns
  #   only, so repeated right keys never duplicate rows.
  #
  # Keys are encoded as `arrow-row` bytes (see `Prism::RowKeys`), so the hash
  # table holds a byte view per row instead of a boxed `Array(Value)`. Payload
  # columns stay in Arrow and are gathered with `Arrow.take_record_batch`, which
  # accepts a nullable index array and therefore produces the null rows an outer
  # join needs.
  module Join
    extend self

    VALID_TYPES = {:inner, :left, :right, :full, :outer, :semi, :anti}

    def execute(
      left : DataFrame,
      right : DataFrame,
      on : String | Symbol | Enumerable | Nil,
      left_on : String | Symbol | Enumerable | Nil,
      right_on : String | Symbol | Enumerable | Nil,
      how : Symbol,
      suffix : String,
      nulls_equal : Bool,
      coalesce : Bool?,
    ) : DataFrame
      how = :full if how == :outer
      unless VALID_TYPES.includes?(how)
        raise ArgumentError.new(
          "how must be one of #{VALID_TYPES.to_a.join(", ")} (got #{how})"
        )
      end

      left_keys, right_keys = resolve_keys(on, left_on, right_on)
      left_batch = left.to_arrow
      right_batch = right.to_arrow
      left_key_arrays = fetch_columns(left_batch, left_keys)
      right_key_arrays = fetch_columns(right_batch, right_keys)
      should_coalesce = coalesce.nil? ? how != :full : coalesce

      # Match in a lossless common dtype; the output keeps the left key's dtype,
      # so a coalesced right/full join needs the right key to fit it.
      match_dtypes = resolve_key_dtypes(
        left_keys, left_key_arrays, right_key_arrays, how, should_coalesce
      )
      left_rows, right_rows = match(
        cast_for_match(left_key_arrays, match_dtypes),
        cast_for_match(right_key_arrays, match_dtypes),
        left_keys,
        how,
        nulls_equal,
      )

      if {:semi, :anti}.includes?(how)
        taken = take_rows(left_batch, left_rows, left_batch.schema)
        return DataFrame.new(left_batch.schema, [taken])
      end

      # Outer joins introduce nulls, so the gathered batches use a relaxed
      # schema; `compose` restores the precise nullability afterwards.
      left_taken = take_rows(left_batch, left_rows, relaxed(left_batch.schema))
      right_taken = take_rows(right_batch, right_rows, relaxed(right_batch.schema))

      compose(
        left_taken,
        right_taken,
        left_batch.schema,
        right_batch.schema,
        left_keys,
        right_keys,
        how,
        suffix,
        should_coalesce,
      )
    end

    # ameba:disable Metrics/CyclomaticComplexity
    private def match(
      left_columns : Array(Arrow::ArrayBase),
      right_columns : Array(Arrow::ArrayBase),
      names : Array(String),
      how : Symbol,
      nulls_equal : Bool,
    ) : Tuple(Array(UInt32?), Array(UInt32?))
      # Keys are compared as canonical bytes, so `-0.0`/`0.0` and NaN payloads
      # are one key each rather than distinct total-order values.
      left_columns = RowKeys.canonical(left_columns)
      right_columns = RowKeys.canonical(right_columns)

      converter = RowKeys.converter(left_columns, names)
      left_rows_encoded = converter.convert_columns(left_columns)
      right_rows_encoded = converter.convert_columns(right_columns)

      # Null keys never match unless asked to, so only complete rows are indexed
      # and only complete rows probe the table.
      left_guards = nulls_equal ? [] of Arrow::NullBuffer : RowKeys.null_guards(left_columns)
      right_guards = nulls_equal ? [] of Arrow::NullBuffer : RowKeys.null_guards(right_columns)

      index = Hash(Arrow::Row, Array(Int32)).new
      right_count = right_rows_encoded.num_rows

      right_count.times do |row|
        next unless RowKeys.complete?(right_guards, row)

        (index[right_rows_encoded.row(row)] ||= [] of Int32) << row
      end

      left_rows = [] of UInt32?
      right_rows = [] of UInt32?
      matched_right = Set(Int32).new
      left_count = left_rows_encoded.num_rows

      left_count.times do |row|
        candidates = if RowKeys.complete?(left_guards, row)
                       index[left_rows_encoded.row(row)]?
                     end

        if candidates
          case how
          when :semi
            left_rows << row.to_u32
          when :anti
            # matched rows are excluded
          else
            candidates.each do |candidate|
              left_rows << row.to_u32
              right_rows << candidate.to_u32
              matched_right << candidate
            end
          end
        else
          case how
          when :anti
            left_rows << row.to_u32
          when :left, :full
            left_rows << row.to_u32
            right_rows << nil
          end
        end
      end

      if how == :right || how == :full
        right_count.times do |row|
          next if matched_right.includes?(row)

          left_rows << nil
          right_rows << row.to_u32
        end
      end

      {left_rows, right_rows}
    end

    # ameba:disable Metrics/CyclomaticComplexity
    private def compose(
      left_taken : Arrow::RecordBatch,
      right_taken : Arrow::RecordBatch,
      left_schema : Arrow::Schema,
      right_schema : Arrow::Schema,
      left_keys : Array(String),
      right_keys : Array(String),
      how : Symbol,
      suffix : String,
      coalesce : Bool,
    ) : DataFrame
      left_fields = left_schema.fields.to_a
      right_fields = right_schema.fields.to_a
      left_missing = how == :right || how == :full
      right_missing = how == :left || how == :full

      columns = [] of Arrow::ArrayBase
      fields = [] of Arrow::Field
      names = [] of String

      left_fields.each_with_index do |field, index|
        column = left_taken.column(index)

        # A right/full join can leave the left side empty for a row; the key
        # value then comes from the right side instead.
        if coalesce && left_missing && (pair = left_keys.index(field.name))
          right_name = right_keys[pair]
          right_index = right_fields.index { |candidate| candidate.name == right_name }
          if right_index
            other = right_taken.column(right_index)
            # The two keys match in their common dtype, but the output column is
            # the left one; a coalesced right/full join was only allowed when the
            # right key fits it, so this cast is lossless.
            if other.data_type != field.data_type
              other = Arrow.cast(other, field.data_type).as(Arrow::ArrayBase)
            end
            column = Datums.zip(Arrow.is_not_null(column), column, other)
          end
        end

        columns << column
        fields << Arrow::Field.new(field.name, column.data_type, left_missing || field.nullable?)
        names << field.name
      end

      right_fields.each_with_index do |field, index|
        # Coalescing keeps one key column: the right *key* is dropped, whatever it
        # is called, because `left_on`/`right_on` may name different columns. A
        # right column that merely shares a name with a left key is a payload and
        # takes the suffix below instead of disappearing.
        next if coalesce && right_keys.includes?(field.name)

        name = field.name
        name = "#{name}#{suffix}" if names.includes?(name)
        raise DuplicateColumn.new(name) if names.includes?(name)

        columns << right_taken.column(index)
        fields << Arrow::Field.new(name, field.data_type, right_missing || field.nullable?)
        names << name
      end

      schema = Arrow::Schema.new(fields)
      DataFrame.new(schema, [Arrow::RecordBatch.try_new(schema, columns)])
    end

    # Gathers rows with a nullable index array, building the batch against
    # `schema`. `Arrow.take_record_batch` cannot be used: it reuses the source
    # schema, which may declare columns non-nullable that an outer join nulls.
    private def take_rows(
      batch : Arrow::RecordBatch,
      rows : Array(UInt32?),
      schema : Arrow::Schema,
    ) : Arrow::RecordBatch
      indices = Arrow::PrimitiveArray(UInt32).from_nullable(rows)
      columns = batch.columns.map { |column| Arrow.take(column, indices) }

      Arrow::RecordBatch.try_new(schema, columns)
    end

    private def relaxed(schema : Arrow::Schema) : Arrow::Schema
      Arrow::Schema.new(
        schema.fields.to_a.map do |field|
          Arrow::Field.new(field.name, field.data_type, true)
        end
      )
    end

    # Normalizes and validates `on:`/`left_on:`/`right_on:` into the left and
    # right key names. Raises `ArgumentError` for an unusable combination.
    def resolve_keys(
      on : String | Symbol | Enumerable | Nil,
      left_on : String | Symbol | Enumerable | Nil,
      right_on : String | Symbol | Enumerable | Nil,
    ) : Tuple(Array(String), Array(String))
      unless on.nil?
        unless left_on.nil? && right_on.nil?
          raise ArgumentError.new("pass either on:, or left_on:/right_on:, not both")
        end

        names = column_names(on)
        raise ArgumentError.new("join needs at least one key") if names.empty?

        return {names, names}
      end

      if left_on.nil? || right_on.nil?
        raise ArgumentError.new("join needs on:, or both left_on: and right_on:")
      end

      left_names = column_names(left_on)
      right_names = column_names(right_on)
      if left_names.size != right_names.size
        raise ArgumentError.new("left_on and right_on must name the same number of keys")
      end

      {left_names, right_names}
    end

    # Normalizes `on:`/`left_on:`/`right_on:` arguments to column names.
    def column_names(value : String | Symbol | Enumerable) : Array(String)
      case value
      when String then [value]
      when Symbol then [value.to_s]
      else             value.map(&.to_s).to_a
      end
    end

    private def fetch_columns(
      batch : Arrow::RecordBatch,
      names : Array(String),
    ) : Array(Arrow::ArrayBase)
      names.map do |name|
        batch.column_by_name(name) || raise ColumnNotFound.new(name, batch.column_names)
      end
    end

    # The dtype each key pair matches in.
    #
    # Identical dtypes match as they are. Otherwise the widest **lossless**
    # numeric dtype is used (`Int32` against `Int64` matches as `Int64`), the rule
    # Polars applies before hashing. A coalesced right/full join writes the key
    # into the *left* column, so when the common dtype is wider than the left one
    # there is nowhere to put a right-only key: that is refused with the advice to
    # cast the keys, rather than wrapping or nulling the value.
    private def resolve_key_dtypes(
      names : Array(String),
      left : Array(Arrow::ArrayBase),
      right : Array(Arrow::ArrayBase),
      how : Symbol,
      coalesce : Bool,
    ) : Array(Arrow::DataType)
      left.map_with_index do |array, index|
        counterpart = right[index]
        left_type = array.data_type
        right_type = counterpart.data_type
        next left_type if left_type == right_type

        common = lossless_common(left_type, right_type) ||
                 raise DtypeError.new(
                   "join key #{names[index].inspect} has dtype #{left_type} on the left " \
                   "and #{right_type} on the right; cast one side explicitly"
                 )

        if coalesce && (how == :right || how == :full) && common != left_type
          raise DtypeError.new(
            "join key #{names[index].inspect} is #{left_type} on the left and " \
            "#{right_type} on the right; a coalesced #{how} join would have to " \
            "store the right key in #{left_type} — cast the keys explicitly"
          )
        end

        common
      end
    end

    # The widest dtype both keys read losslessly, or `nil` when there is none.
    #
    # Integers widen to the wider width (signed with signed, unsigned with
    # unsigned, a small unsigned into a signed that holds it); floats widen to the
    # wider float. An integer with a float, or `UInt64` with a signed width, has
    # no lossless common dtype — the same line Polars draws.
    private def lossless_common(
      left : Arrow::DataType,
      right : Arrow::DataType,
    ) : Arrow::DataType?
      return nil unless (left.integer? && right.integer?) ||
                        (left.floating? && right.floating?)

      Coerce.unify(left, right)
    rescue DtypeError
      nil
    end

    private def cast_for_match(
      arrays : Array(Arrow::ArrayBase),
      dtypes : Array(Arrow::DataType),
    ) : Array(Arrow::ArrayBase)
      arrays.map_with_index do |array, index|
        target = dtypes[index]
        array.data_type == target ? array : Arrow.cast(array, target).as(Arrow::ArrayBase)
      end
    end
  end

  class DataFrame
    # Joins two frames on shared or matching keys.
    #
    # ```
    # df.join(other, on: "id", how: :left)
    # df.join(other, left_on: "user_id", right_on: "id", how: :inner)
    # df.join(other, on: ["region", "month"], how: :full, coalesce: true)
    # ```
    #
    # `how` is `:inner` (default), `:left`, `:right`, `:full` (alias `:outer`),
    # `:semi`, or `:anti`. Null keys do not match unless `nulls_equal: true`.
    # Colliding non-key columns from the right side get `suffix` (`_right`).
    #
    # The right **key** column is coalesced away by default for inner, left and
    # right joins (and for full only with `coalesce: true`) — it is the right key
    # whether or not `left_on`/`right_on` name it the same as the left one. A
    # right column that merely shares a name with a left key is a payload, so it
    # stays with the suffix. `coalesce: false` keeps both key columns.
    #
    # Key dtypes may differ when a lossless numeric common dtype exists:
    # `Int32` against `Int64` matches as `Int64` and the output keeps the left
    # key's dtype. A coalesced right/full join needs the right key to fit the
    # left dtype (otherwise it is refused with the advice to cast), and pairs
    # with no lossless common dtype (integer against float, `UInt64` against a
    # signed width) raise `Prism::DtypeError`.
    def join(
      other : DataFrame,
      *,
      on : String | Symbol | Enumerable | Nil = nil,
      left_on : String | Symbol | Enumerable | Nil = nil,
      right_on : String | Symbol | Enumerable | Nil = nil,
      how : Symbol = :inner,
      suffix : String = "_right",
      nulls_equal : Bool = false,
      coalesce : Bool? = nil,
    ) : DataFrame
      Join.execute(
        self,
        other,
        on,
        left_on,
        right_on,
        how,
        suffix,
        nulls_equal,
        coalesce,
      )
    end
  end
end
