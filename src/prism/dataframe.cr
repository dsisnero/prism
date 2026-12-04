module Prism
  # An immutable, column-oriented table backed by Arrow record batches.
  #
  # A frame owns one schema and one or more batches, all of which must share
  # that schema. Element-wise operations map over the batches and keep the
  # chunking; operations that reorder rows collapse them later, and a
  # column-level expression (`shift`, `rank`) collapses them first because it
  # reads the whole column.
  class DataFrame
    getter schema : Arrow::Schema

    # The backing batches. Treat as read-only; all verbs return new frames.
    getter batches : Array(Arrow::RecordBatch)

    # Raises `Prism::SchemaError` unless every batch fits `schema`.
    #
    # A batch that carries no nulls in a column the schema declares nullable is
    # re-declared with `schema`'s field — its data cannot violate the looser
    # contract, and the columns are shared rather than copied — so a frame built
    # from chunks whose nullability was inferred per-chunk (a chunk with no null
    # declares a non-null field) still works. The opposite direction is refused:
    # a nullable batch may carry nulls a non-null field promises it cannot.
    #
    # The message names the first unfixable difference (`column v: Int64 vs
    # Utf8`, `column v: expected non-null, got nullable`); listing column names
    # was useless when the names agreed and only the dtype or nullability did
    # not.
    def initialize(@schema : Arrow::Schema, @batches : Array(Arrow::RecordBatch))
      @batches = @batches.map_with_index do |batch, index|
        next batch if batch.schema == @schema

        # `union` answers "what would both sides accept"; when that is already
        # this frame's schema, the batch only promised more than the frame does,
        # so restamping it loses nothing.
        if widened = SchemaDiff.union(@schema, batch.schema)
          next Arrow::RecordBatch.try_new(@schema, batch.columns) if widened == @schema
        end

        difference = SchemaDiff.difference(@schema, batch.schema) || "schema differs"
        raise SchemaError.new(
          "batch #{index} schema does not match the frame schema (#{difference})"
        )
      end
    end

    # Total rows across all chunks.
    def row_count : Int64
      @batches.sum(&.num_rows.to_i64)
    end

    def column_count : Int32
      @schema.fields.len
    end

    def shape : NamedTuple(rows: Int64, columns: Int32)
      {rows: row_count, columns: column_count}
    end

    def column_names : Array(String)
      @schema.fields.map(&.name)
    end

    def dtypes : Hash(String, Arrow::DataType)
      @schema.fields.each_with_object({} of String => Arrow::DataType) do |field, memo|
        memo[field.name] = field.data_type
      end
    end

    def empty? : Bool
      row_count == 0
    end

    # Returns the column `name`.
    #
    # Raises `Prism::ColumnNotFound`, naming the column and listing the columns
    # that do exist.
    def [](name : String | Symbol) : Series
      self[name]? || raise ColumnNotFound.new(name.to_s, column_names)
    end

    # Returns the column `name`, or `nil` when it does not exist.
    def []?(name : String | Symbol) : Series?
      found = @schema.fields.find(name.to_s)
      return nil unless found

      index, field = found
      Series.new(field.name, @batches.map(&.column(index)), field.data_type)
    end

    # Rows in `range`; the same rules as `#slice(range)`, including negative and
    # omitted endpoints.
    #
    # ```
    # df[1..3]
    # df[-2..]
    # ```
    #
    # The type parameters are explicit so this overload outranks the column-list
    # one below: a `Range` is `Enumerable`, so a bare `Range` restriction loses
    # to `Enumerable(T)` during dispatch and `df[1..3]` would be read as column
    # names.
    def [](range : Range(B, E)) : DataFrame forall B, E
      slice(range)
    end

    # Columns by name: `df[["region", "price"]]` projects them.
    #
    # Kept separate from `#[](name)`, which returns a `Series`, so a bracket
    # call is a column or a list of columns and rows always come from a `Range`.
    def [](names : Enumerable(T)) : DataFrame forall T
      self.select(names.map { |name| Prism.col(name).as(Expr) })
    end

    def each_batch(& : Arrow::RecordBatch ->) : Nil
      @batches.each { |batch| yield batch }
    end

    # Edge: yields each row as a `Hash` keyed by column name, in schema order.
    #
    # Rows are a materialization boundary. Each column chunk is converted to
    # Crystal values once per batch, then rows are read out of those arrays, so
    # a row costs one hash allocation rather than a fresh decode per column.
    # Values follow `Prism::Value`: nulls are `nil`, temporals are `Time`,
    # decimals are `BigDecimal`, and nested cells are containers.
    #
    # Use `#each_batch` when the Arrow buffers are what you want; this is for
    # the row-shaped world (JSON, templates, hand checks).
    def each_row(& : RowHash ->) : Nil
      names = column_names
      @batches.each do |batch|
        columns = names.map { |name| Values.extract(batch[name]) }
        batch.num_rows.times do |index|
          values = {} of String => Value
          names.each_with_index { |name, position| values[name] = columns[position][index] }
          yield values
        end
      end
    end

    # Edge: every row as a name-keyed `Hash`, in frame order.
    #
    # ```
    # df.rows.first["region"] # => "east"
    # ```
    def rows : Array(RowHash)
      out = [] of RowHash
      each_row { |row| out << row }
      out
    end

    # Edge: one row by position, as a name-keyed `Hash`.
    #
    # Raises `IndexError` when `index` is outside the frame, matching
    # `Series#[]`; negative indices are not accepted (use `#slice(range)` for
    # Ruby-style row ranges).
    def row(index : Int) : RowHash
      batch, offset = locate_row(index)
      values = {} of String => Value
      column_names.each_with_index do |name, position|
        values[name] = Values.extract_at(batch.column(position), offset)
      end
      values
    end

    # Returns the frame as one Arrow batch, concatenating chunks if needed.
    #
    # A single-chunk frame returns its batch without copying.
    def to_arrow : Arrow::RecordBatch
      return Arrow::RecordBatch.new_empty(@schema) if @batches.empty?
      return @batches.first if @batches.size == 1

      Arrow.concat_batches(@schema, @batches)
    end

    # The input a verb's expressions need: this frame, or a one-batch copy when
    # one of them is column-level and the frame is chunked.
    #
    # `select`, `with_column` and `filter` evaluate one chunk at a time, which is
    # right for a row-local expression and wrong for `shift`/`diff`/`rank` — those
    # read the whole column, so a chunked frame has to become one batch first.
    # The output is then a single batch, the same trade `sort_by` and `group_by`
    # already make (`Prism::Expr#column_level?`).
    protected def consolidated_for(exprs : Enumerable(Expr)) : DataFrame
      return self if @batches.size <= 1
      return self unless exprs.any?(&.column_level?)

      DataFrame.new(@schema, [to_arrow])
    end

    # First `n` rows. Returns `self` when `n` covers the whole frame.
    def head(n : Int) : DataFrame
      raise ArgumentError.new("n must be >= 0 (got #{n})") if n < 0
      return self if n >= row_count

      slice(0, n)
    end

    # Last `n` rows. Returns `self` when `n` covers the whole frame.
    def tail(n : Int) : DataFrame
      raise ArgumentError.new("n must be >= 0 (got #{n})") if n < 0
      return self if n >= row_count

      slice((row_count - n.to_i64).to_i, n)
    end

    # `length` rows starting at `offset`, clamped to the available rows.
    #
    # Slices that fall inside one chunk stay a view of that chunk.
    def slice(offset : Int, length : Int) : DataFrame
      raise ArgumentError.new("offset must be >= 0 (got #{offset})") if offset < 0
      raise ArgumentError.new("length must be >= 0 (got #{length})") if length < 0

      selected = [] of Arrow::RecordBatch
      position = 0_i64
      remaining = length.to_i64

      @batches.each do |batch|
        break if remaining <= 0

        width = batch.num_rows.to_i64
        next_position = position + width

        if next_position <= offset
          position = next_position
          next
        end

        start = Math.max(offset.to_i64 - position, 0_i64)
        take = Math.min(width - start, remaining)
        if take > 0
          selected << batch.slice(start.to_i32, take.to_i32)
          remaining -= take
        end

        position = next_position
      end

      DataFrame.new(@schema, selected)
    end

    # Rows in `range`, with Ruby's `Array#[]` index rules.
    #
    # A negative endpoint counts from the end, an omitted endpoint runs to the
    # edge of the frame, `...` excludes its end, and bounds clamp to the
    # available rows. Clamping is the one deliberate difference from Ruby,
    # which returns `nil` for an out-of-range start: a frame is always a frame,
    # so `df[5..9]` on three rows is empty rather than absent.
    #
    # ```
    # df[1..3]  # rows 1, 2, 3
    # df[1...3] # rows 1, 2
    # df[2..]   # rows 2 onwards
    # df[..1]   # rows 0 and 1
    # df[-2..]  # the last two rows
    # ```
    def slice(range : Range) : DataFrame
      total = row_count
      first = row_bound(range.begin, total, 0_i64)
      last = range.end
      finish = last.nil? ? total : row_bound(last, total, total) + (range.excludes_end? ? 0 : 1)

      return DataFrame.new(@schema, [] of Arrow::RecordBatch) if finish <= first

      slice(first.to_i, (finish - first).to_i)
    end

    # Ruby-style row bound: a negative index counts from the end, `nil` means
    # the edge of the frame, and the result clamps to the available rows.
    private def row_bound(index : Int?, total : Int64, default : Int64) : Int64
      return default if index.nil?

      resolved = index.to_i64
      resolved += total if resolved < 0
      resolved.clamp(0_i64, total)
    end

    # Batch and in-batch offset holding row `index`; raises `IndexError` outside
    # the frame. Shared by `#row` and the generated typed-frame rows.
    private def locate_row(index : Int) : Tuple(Arrow::RecordBatch, Int32)
      total = row_count
      if index < 0 || index >= total
        raise IndexError.new("row #{index} is outside frame of #{total} rows")
      end

      remaining = index.to_i64
      @batches.each do |batch|
        width = batch.num_rows.to_i64
        return {batch, remaining.to_i32} if remaining < width

        remaining -= width
      end

      raise IndexError.new("row #{index} is outside frame of #{total} rows")
    end

    def ==(other : DataFrame) : Bool
      @schema == other.schema && @batches == other.batches
    end

    def to_s(io : IO) : Nil
      io << "DataFrame(" << row_count << " rows x " << column_count << " columns)"
    end
  end
end
