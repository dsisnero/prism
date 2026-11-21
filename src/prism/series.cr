module Prism
  # A single named column, stored as one or more Arrow chunks.
  #
  # A column borrows the chunking of its frame: a frame with three batches
  # yields a series with three chunks. `Array` was chosen over introducing a
  # chunked-array type because `arrow-rs` deliberately has no `ChunkedArray` and
  # recommends `Vec<ArrayRef>` for exactly this: one buffer set per chunk, and
  # no consolidated copy until someone asks for one.
  #
  # Everything here works chunk-at-a-time. Materialization happens only at the
  # edges — `#to_a`, `#to_arrow`, and `#each` — never inside an aggregate.
  class Series
    # Column names inside the temporary frame a series verb evaluates against.
    # They are fixed rather than derived from `@name`, so a series named like the
    # other operand cannot collide with it.
    LEFT_COLUMN  = "__series_left"
    RIGHT_COLUMN = "__series_right"

    getter name : String
    getter chunks : Array(Arrow::ArrayBase)
    getter dtype : Arrow::DataType

    # The reduction an aggregate applies, chosen once and run per chunk.
    enum Reduce
      Sum
      Min
      Max
    end

    # Builds a series from already-aligned Arrow chunks.
    #
    # Raises `Prism::DtypeError` if any chunk's dtype differs from `dtype`.
    def initialize(@name : String, chunks : Enumerable, @dtype : Arrow::DataType)
      @chunks = chunks.map(&.as(Arrow::ArrayBase)).to_a
      @chunks.each do |chunk|
        next if chunk.data_type == @dtype

        raise DtypeError.new(
          "#{@name.inspect}: chunk dtype #{chunk.data_type} does not match #{@dtype}"
        )
      end
    end

    # Total rows across all chunks, including nulls.
    def size : Int64
      @chunks.sum(&.len.to_i64)
    end

    # Non-null rows across all chunks.
    def count : Int64
      @chunks.sum(&.count.to_i64)
    end

    # Null rows across all chunks, counted from validity buffers only.
    def null_count : Int64
      @chunks.sum(&.null_count.to_i64)
    end

    # Whether the column holds no rows, including the zero-chunk series a
    # filtered-to-nothing frame yields.
    def empty? : Bool
      size == 0
    end

    # Edge: yields each Arrow chunk without combining them.
    def each_chunk(& : Arrow::ArrayBase ->) : Nil
      @chunks.each { |chunk| yield chunk }
    end

    # Edge: materializes every value as a Crystal value, nulls as `nil`.
    def to_a : Array(Value)
      @chunks.flat_map { |chunk| Values.extract(chunk) }
    end

    # Edge: yields each value. Materializes one chunk at a time, not the column.
    def each(& : Value ->) : Nil
      @chunks.each do |chunk|
        Values.extract(chunk).each { |value| yield value }
      end
    end

    # Returns the value at `index`, which may be `nil` for a null slot.
    #
    # Raises `IndexError` when `index` is outside the series.
    def [](index : Int) : Value
      chunk, local = locate(index)
      Values.extract_at(chunk, local)
    end

    # Returns the value at `index`, or `nil` when it is null or out of range.
    def []?(index : Int) : Value
      return nil if index < 0 || index >= size

      chunk, local = locate(index)
      Values.extract_at(chunk, local)
    end

    # Element-wise null test, one boolean per row.
    #
    # Named for the operation rather than as a Crystal predicate: it builds a
    # column, so `null?` would misrepresent it (same reasoning as `Expr#is_null`).
    # ameba:disable Naming/PredicateName
    def is_null : Series
      chunks = @chunks.map { |chunk| Arrow.is_null(chunk).as(Arrow::ArrayBase) }

      Series.new(@name, chunks, Arrow::DataType.boolean)
    end

    # Replaces nulls, keeping this column's dtype.
    def fill_null(value : Value) : Series
      # The same rule the frame-wide verb applies: a replacement has to fit the
      # column's family, or a string column would be "filled" with 0 and become
      # "0". Values that only materialize from Arrow (decimals, intervals,
      # containers) keep the old path, which rejects them deeper down.
      if literal = literal_dtype_of(value)
        unless Coerce.fillable?(@dtype, literal)
          raise DtypeError.new(
            "cannot fill #{@name.inspect} (#{@dtype}) with #{literal}; " \
            "cast the replacement explicitly"
          )
        end
      end

      filler = Arrow::Scalar(Arrow::ArrayBase).new(
        Aggregates.array(value, @dtype)
      )
      chunks = @chunks.map do |chunk|
        Datums.zip(Arrow.is_not_null(chunk), chunk, filler).as(Arrow::ArrayBase)
      end

      Series.new(@name, chunks, @dtype)
    end

    # Replaces nulls with the previous (`:forward`) or next (`:backward`) valid
    # value, keeping this column's dtype.
    #
    # The whole series is one column to the kernel, so the carry crosses chunk
    # boundaries: `fill_null(strategy: :forward)` on a three-chunk series gives
    # the same values as on the same rows in one chunk. A leading null
    # (`:forward`) or trailing null (`:backward`) stays null.
    #
    # The dtype must have an `arrow-cr` fill kernel — numeric, temporal,
    # boolean, string or binary. Anything else (a list, a struct, a dictionary,
    # a run-end encoding) raises `Prism::DtypeError` naming the column, because
    # this series asked for it specifically; the frame-wide verb skips it
    # instead.
    def fill_null(strategy : Symbol) : Series
      FillNullStrategy.require_strategy(strategy)
      unless FillNullStrategy.supported?(@dtype)
        raise DtypeError.new(
          "cannot fill #{@name.inspect} #{strategy} (#{@dtype}); fill_null " \
          "supports numeric, temporal, boolean, string and binary columns"
        )
      end

      column = Arrow::ChunkedArray.new(@chunks, @dtype)
      filled = if strategy == :forward
                 Arrow.fill_null_forward(column)
               else
                 Arrow.fill_null_backward(column)
               end

      Series.new(@name, filled.chunks, @dtype)
    end

    # Whether each value is in `values`, as a boolean column — the mask form of
    # `Expr#is_in`, for `DataFrame#filter`:
    #
    # ```
    # df.filter(df["title"].is_in(titles))
    # ```
    #
    # Both forms run the same code (`Prism::Membership`), so the coercion rule,
    # the null rule and the kernel cannot drift between them. Nulls follow
    # comparisons: a null cell yields a null mask bit and `filter` drops that row.
    # `nulls_equal: true` treats null as a value instead, matching only when the
    # set contains null. The set may be any `Enumerable` of Crystal values or an
    # already-encoded `Arrow::ArrayBase`, and it is unified with the column's
    # dtype, so `Int64` columns accept `Int32` literals; a set with no common
    # dtype raises `Prism::DtypeError` before any chunk is read.
    # ameba:disable Naming/PredicateName
    def is_in(values : Enumerable(T), *, nulls_equal : Bool = false) : Series forall T
      is_in(Arrow.array(values.to_a), nulls_equal: nulls_equal)
    end

    # ameba:disable Naming/PredicateName
    def is_in(values : Arrow::ArrayBase, *, nulls_equal : Bool = false) : Series
      # Validate up front: an empty series has no chunk to fail on.
      Membership.target(@dtype, values.data_type)
      chunks = @chunks.map do |chunk|
        Membership.matches(chunk, values, nulls_equal).as(Arrow::ArrayBase)
      end

      Series.new(@name, chunks, Arrow::DataType.boolean)
    end

    # Converts to `target`, casting each chunk.
    # The dtype of a `Value` that is also a literal (everything `Prism.lit`
    # accepts), or nil for the values that only exist after materialization.
    private def literal_dtype_of(value : Value) : Arrow::DataType?
      # Normalized the way `Prism.lit` normalizes: a width is not part of the
      # literal's meaning, so `0_i32` and `0_i64` both mean `Int64`.
      case value
      when Nil                                    then Arrow::DataType.null
      when Bool                                   then Arrow::DataType.boolean
      when String                                 then Arrow::DataType.utf8
      when Bytes                                  then Arrow::DataType.binary
      when Time                                   then Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)
      when Int8, Int16, Int32, Int64, Int128      then Arrow::DataType.int64
      when UInt8, UInt16, UInt32, UInt64, UInt128 then Arrow::DataType.uint64
      when Float32, Float64                       then Arrow::DataType.float64
      else                                             nil
      end
    end

    # Casts the chunk to another dtype, refusing to invent nulls: a value the
    # target cannot represent raises `Prism::DtypeError` instead of becoming
    # null (`Coerce.cast_exact`, the same path `DataFrame#cast` and the `cast`
    # expression use).
    #
    # `strict: false` is Polars' `strict=False`: such a value becomes null. A
    # `Series` carries no nullability flag, so unlike the frame and expression
    # forms there is nothing to widen — the nulls simply appear.
    def cast(target : Arrow::DataType, *, strict : Bool = true) : Series
      return self if target == @dtype

      chunks = @chunks.map do |chunk|
        casted = if strict
                   Coerce.cast_exact(chunk, target, "series #{@name.inspect}")
                 else
                   Coerce.cast(chunk, target)
                 end
        casted.as(Arrow::ArrayBase)
      end

      Series.new(@name, chunks, target)
    end

    # Element-wise comparisons, producing a boolean series.
    #
    # `==`, `!=`, `<`, `<=`, `>`, `>=` accept another series or a scalar. Both
    # forms run through the expression layer (`Prism::Binary` over a temporary
    # frame), so the coercion rule is the one `col("a") > col("b")` follows:
    # `series > 10` casts `10` to the column's dtype when that is lossless and
    # widens both sides otherwise (§8.2), and an `Int64` series can be compared
    # with a `Float64` one. Comparing a numeric series with a string still raises
    # `Prism::DtypeError`.
    #
    # The result is built for `DataFrame#filter`, which takes a boolean mask:
    #
    # ```
    # df.filter(df["price"] > 10)
    # ```
    #
    # Nulls propagate, so a null comparison yields a null mask bit and that row
    # is dropped, exactly as an expression predicate behaves.
    #
    # Never use `==` to compare two series for structural equality: it returns a
    # series, which is always truthy. Use `#same_as?`.
    def ==(other : Series) : Series
      compare(BinaryOp::Eq, other)
    end

    def ==(other : LiteralInput) : Series
      compare(BinaryOp::Eq, other)
    end

    def !=(other : Series) : Series
      compare(BinaryOp::Neq, other)
    end

    def !=(other : LiteralInput) : Series
      compare(BinaryOp::Neq, other)
    end

    def <(other : Series) : Series
      compare(BinaryOp::Lt, other)
    end

    def <(other : LiteralInput) : Series
      compare(BinaryOp::Lt, other)
    end

    def <=(other : Series) : Series
      compare(BinaryOp::LtEq, other)
    end

    def <=(other : LiteralInput) : Series
      compare(BinaryOp::LtEq, other)
    end

    def >(other : Series) : Series
      compare(BinaryOp::Gt, other)
    end

    def >(other : LiteralInput) : Series
      compare(BinaryOp::Gt, other)
    end

    def >=(other : Series) : Series
      compare(BinaryOp::GtEq, other)
    end

    def >=(other : LiteralInput) : Series
      compare(BinaryOp::GtEq, other)
    end

    # Element-wise arithmetic, producing a series with the left operand's name.
    #
    # The same expression nodes the `Expr` operators build, evaluated over a
    # temporary one- or two-column frame, so dtype unification, null propagation,
    # integer division by zero (`Arrow` raises) and the `DtypeError` for a string
    # column all behave exactly as `col("a") + col("b")` does. A series of a
    # different name is combined by position; its name is not used.
    #
    # ```
    # df["price"] * df["qty"]
    # df["price"] * 1.2
    # ```
    def +(other : Series) : Series
      elementwise(BinaryOp::Add, other)
    end

    def +(other : Number) : Series
      elementwise(BinaryOp::Add, other)
    end

    def -(other : Series) : Series
      elementwise(BinaryOp::Sub, other)
    end

    def -(other : Number) : Series
      elementwise(BinaryOp::Sub, other)
    end

    def *(other : Series) : Series
      elementwise(BinaryOp::Mul, other)
    end

    def *(other : Number) : Series
      elementwise(BinaryOp::Mul, other)
    end

    def /(other : Series) : Series
      elementwise(BinaryOp::Div, other)
    end

    def /(other : Number) : Series
      elementwise(BinaryOp::Div, other)
    end

    def %(other : Series) : Series
      elementwise(BinaryOp::Rem, other)
    end

    def %(other : Number) : Series
      elementwise(BinaryOp::Rem, other)
    end

    # Negation, as `-series` (`Expr#-` builds the same `Neg` node).
    def - : Series
      run_expression(one_column_schema, @chunks.map { |chunk| [chunk] }, Neg.new(left_column))
    end

    # Structural equality: name, dtype and chunk contents.
    def same_as?(other : Series) : Bool
      @name == other.name && @dtype == other.dtype && @chunks == other.chunks
    end

    # Distinct values, keeping the first occurrence of each in original order.
    # Nulls are a value, so at most one null survives. Floats are canonicalized
    # before keying (`Prism::RowKeys`), so `-0.0` and `0.0` are one value and so
    # is every NaN.
    def unique : Series
      return self if size <= 1

      array = RowKeys.canonical(to_arrow)
      rows = RowKeys.converter([array], [@name]).convert_columns([array])
      kept = RowKeys.first_occurrences(rows)
      return self if kept.size == array.len

      selected = Arrow::PrimitiveArray(UInt32).from_values(kept)
      Series.new(@name, [Arrow.take(array, selected)] of Arrow::ArrayBase, @dtype)
    end

    # Sorts the values, ascending with nulls last unless asked otherwise —
    # `DataFrame#sort_by`'s defaults, so the two spellings agree.
    #
    # Sorting reorders rows, so the result is one chunk whatever the input's
    # chunking was. An empty or single-row series is returned as it is.
    def sort(*, order : Symbol = :asc, nulls : Symbol = :last) : Series
      return self if size <= 1

      column = to_arrow
      options = Arrow::SortOptions.new(order == :desc, nulls == :first)
      indices = SortEngine.indices([Arrow::SortColumn.new(column, options)])

      Series.new(@name, [Arrow.take(column, indices)] of Arrow::ArrayBase, @dtype)
    end

    # The first `count` rows, as views into the existing chunks — nothing is
    # copied unless a row has to be cut out of the middle of a chunk.
    #
    # Raises `ArgumentError` for a negative count and returns the series itself
    # when the count covers it, exactly as `DataFrame#head` does.
    def head(count : Int) : Series
      raise ArgumentError.new("count must be >= 0 (got #{count})") if count < 0
      return self if count >= size

      slice_rows(0, count.to_i64)
    end

    # The last `count` rows, with the same rule as `#head`.
    def tail(count : Int) : Series
      raise ArgumentError.new("count must be >= 0 (got #{count})") if count < 0
      return self if count >= size

      slice_rows(size - count.to_i64, count.to_i64)
    end

    # Number of distinct values, with null counted as one value (Polars'
    # contract, so `n_unique == unique.size`).
    def n_unique : Int64
      Aggregates.count_distinct(to_arrow, @name)
    end

    # Edge: returns the column as one Arrow array, concatenating chunks.
    #
    # A single-chunk series returns its chunk without copying; multi-chunk
    # concatenation is the one place this type allocates. Aggregates do not use
    # this path.
    def to_arrow : Arrow::ArrayBase
      if @chunks.empty?
        raise UnsupportedOperation.new(
          "#{@name.inspect}: series has no chunks; use #to_a instead of #to_arrow"
        )
      end

      return @chunks.first if @chunks.size == 1

      Arrow.concat(@chunks)
    end

    # Sum of the non-null values, reduced chunk-by-chunk.
    #
    # Integer sums **wrap**, as `Arrow.sum` does (`Int16::MAX + 1` is
    # `Int16::MIN`), so the answer does not depend on how the column was chunked:
    # the per-chunk fold uses Crystal's `&+` rather than the checked `+`, which
    # would have raised `OverflowError` for a total the single-chunk kernel wraps
    # happily. `Prism::GroupedAgg` folds with `&+` for the same reason.
    #
    # Raises `Prism::DtypeError` for non-numeric columns.
    def sum : Value
      ensure_numeric!("sum")
      reduce_numeric(Reduce::Sum)
    end

    # Arithmetic mean of the non-null values, or `nil` when there are none.
    #
    # Raises `Prism::DtypeError` for non-numeric columns.
    def mean : Float64?
      ensure_numeric!("mean")
      total = reduce_numeric(Reduce::Sum)
      rows = count
      return nil if total.nil? || rows == 0

      to_f64(total) / rows.to_f64
    end

    # Smallest non-null value, reduced chunk-by-chunk.
    #
    # Supports numeric, boolean, and string columns; anything else raises
    # `Prism::UnsupportedOperation`.
    def min : Value
      reduce(Reduce::Min)
    end

    # Largest non-null value, reduced chunk-by-chunk. See `#min`.
    def max : Value
      reduce(Reduce::Max)
    end

    def to_s(io : IO) : Nil
      io << "Series(" << @name << ": " << @dtype << ", " << size << " rows, "
      io << null_count << " null)"
    end

    private def reduce(op : Reduce) : Value
      if @dtype.integer? || @dtype.floating?
        reduce_numeric(op)
      elsif @dtype.kind.boolean?
        reduce_boolean(op)
      elsif @dtype.string?
        reduce_string(op)
      else
        raise UnsupportedOperation.new(
          "#{@name.inspect}: #{op.to_s.downcase} is not supported for #{@dtype}"
        )
      end
    end

    private def reduce_numeric(op : Reduce) : Value
      case @dtype.kind
      when .int8?                        then reduce_primitive(Int8, op)
      when .int16?                       then reduce_primitive(Int16, op)
      when .int32?                       then reduce_primitive(Int32, op)
      when .int64?                       then reduce_primitive(Int64, op)
      when Arrow::DataType::Kind::UInt8  then reduce_primitive(UInt8, op)
      when Arrow::DataType::Kind::UInt16 then reduce_primitive(UInt16, op)
      when Arrow::DataType::Kind::UInt32 then reduce_primitive(UInt32, op)
      when Arrow::DataType::Kind::UInt64 then reduce_primitive(UInt64, op)
      when .float16?                     then reduce_primitive(Arrow::Float16, op)
      when .float32?                     then reduce_primitive(Float32, op)
      when .float64?                     then reduce_primitive(Float64, op)
      else
        raise UnsupportedOperation.new(
          "#{@name.inspect}: #{op.to_s.downcase} is not supported for #{@dtype}"
        )
      end
    end

    # Reduces one chunk at a time and folds the partial results, so an aggregate
    # never allocates a consolidated column.
    private def reduce_primitive(klass : T.class, op : Reduce) : T? forall T
      result = nil.as(T?)
      @chunks.each do |chunk|
        array = chunk.as(Arrow::PrimitiveArray(T))
        partial = case op
                  in .sum? then Arrow.sum(array)
                  in .min? then Arrow.min(array)
                  in .max? then Arrow.max(array)
                  end
        next if partial.nil?

        result = if current = result
                   case op
                   in .sum? then fold_sum(current, partial)
                   in .min? then Math.min(current, partial)
                   in .max? then Math.max(current, partial)
                   end
                 else
                   partial
                 end
      end
      result
    end

    # `Arrow.sum` wraps for integers and adds normally for floats, so the fold has
    # to do the same: a chunked column and the same column in one chunk cannot
    # disagree about an overflow. Crystal's `&+` is that wrap.
    private def fold_sum(current : T, partial : T) : T forall T
      {% if T < Int::Primitive %}
        current &+ partial
      {% else %}
        current + partial
      {% end %}
    end

    private def reduce_boolean(op : Reduce) : Bool?
      result = nil.as(Bool?)
      @chunks.each do |chunk|
        array = chunk.as(Arrow::BooleanArray)
        partial = case op
                  in .sum? then raise UnsupportedOperation.new("sum is not supported for Boolean")
                  in .min? then Arrow.min_boolean(array)
                  in .max? then Arrow.max_boolean(array)
                  end
        next if partial.nil?

        result = if current = result
                   case op
                   in .sum? then raise UnsupportedOperation.new("sum is not supported for Boolean")
                   in .min? then current && partial
                   in .max? then current || partial
                   end
                 else
                   partial
                 end
      end
      result
    end

    private def reduce_string(op : Reduce) : String?
      result = nil.as(String?)
      @chunks.each do |chunk|
        partial = string_extreme(chunk, op)
        next if partial.nil?

        result = if current = result
                   better = op.min? ? partial < current : partial > current
                   better ? partial : current
                 else
                   partial
                 end
      end
      result
    end

    private def string_extreme(chunk : Arrow::ArrayBase, op : Reduce) : String?
      kind = chunk.data_type.kind
      if kind.large_utf8?
        array = chunk.as(Arrow::LargeStringArray)
        op.min? ? Arrow.min_string(array) : Arrow.max_string(array)
      elsif kind.utf8_view?
        array = chunk.as(Arrow::StringViewArray)
        op.min? ? Arrow.min_string_view(array) : Arrow.max_string_view(array)
      else
        array = chunk.as(Arrow::StringArray)
        op.min? ? Arrow.min_string(array) : Arrow.max_string(array)
      end
    end

    # Chunk pairs for an element-wise operation. Series whose chunking differs
    # are consolidated first; equal chunking is used as-is.
    private def compare(op : BinaryOp, other : Series) : Series
      elementwise(op, other)
    end

    private def compare(op : BinaryOp, other : LiteralInput) : Series
      run_expression(
        one_column_schema,
        @chunks.map { |chunk| [chunk] },
        Binary.new(op, left_column, Prism.lit(other)),
      )
    end

    # The comparative and arithmetic core: `self <op> other` as an expression over
    # a temporary frame. Doing it this way is what keeps a Series verb and its
    # `Expr` spelling from drifting — one coercion rule, one dtype rule, one
    # kernel, one error.
    private def elementwise(op : BinaryOp, other : Series) : Series
      unless other.size == size
        raise ArgumentError.new(
          "#{@name.inspect}: cannot combine #{size} rows with #{other.size}"
        )
      end

      schema = Arrow::Schema.new([
        Arrow::Field.new(LEFT_COLUMN, @dtype, true),
        Arrow::Field.new(RIGHT_COLUMN, other.dtype, true),
      ])
      columns = aligned_with(other).map { |(left, right)| [left, right] }
      expression = Binary.new(op, left_column, Prism.col(RIGHT_COLUMN))

      run_expression(schema, columns, expression)
    end

    private def elementwise(op : BinaryOp, other : Number) : Series
      run_expression(
        one_column_schema,
        @chunks.map { |chunk| [chunk] },
        Binary.new(op, left_column, Prism.lit(other)),
      )
    end

    # Runs `expression` over a frame built from `columns` (one entry per chunk) and
    # returns the result as a series. The dtype comes from the expression, so an
    # empty series answers with an empty column of the right type instead of
    # raising.
    private def run_expression(
      schema : Arrow::Schema,
      columns : Array(Array(Arrow::ArrayBase)),
      expression : Expr,
    ) : Series
      dtype = expression.dtype(schema)
      return Series.new(@name, [] of Arrow::ArrayBase, dtype) if columns.empty?

      batches = columns.map { |row| Arrow::RecordBatch.try_new(schema, row) }
      DataFrame.new(schema, batches).with_column(@name, expression)[@name]
    rescue error : DtypeError
      # The expression names the dtypes it could not combine; a series verb can
      # also name the column, which is what every other Series error does.
      raise DtypeError.new("#{@name.inspect}: #{error.message}")
    end

    # Chunk pairs that line up row for row. Two series from the same frame share
    # their chunking; anything else is consolidated first, because equal chunk
    # *counts* do not mean equal boundaries.
    private def aligned_with(other : Series) : Array(Tuple(Arrow::ArrayBase, Arrow::ArrayBase))
      aligned = @chunks.size == other.chunks.size &&
                @chunks.zip(other.chunks).all? { |(left, right)| left.len == right.len }
      return [{to_arrow, other.to_arrow}] unless aligned

      @chunks.zip(other.chunks).map { |(left, right)| {left, right} }
    end

    private def one_column_schema : Arrow::Schema
      Arrow::Schema.new([Arrow::Field.new(LEFT_COLUMN, @dtype, true)])
    end

    private def left_column : Col
      Prism.col(LEFT_COLUMN)
    end

    # `length` rows starting at `offset`, cut out of the chunk boundaries without
    # consolidating: each touched chunk contributes a slice.
    private def slice_rows(offset : Int64, length : Int64) : Series
      chunks = [] of Arrow::ArrayBase
      position = 0_i64
      remaining = length

      @chunks.each do |chunk|
        break if remaining <= 0

        width = chunk.len.to_i64
        next_position = position + width
        if next_position <= offset
          position = next_position
          next
        end

        start = Math.max(offset - position, 0_i64)
        take = Math.min(width - start, remaining)
        if take > 0
          chunks << chunk.slice(start.to_i32, take.to_i32)
          remaining -= take
        end
        position = next_position
      end

      # An empty window still answers with one empty chunk when there is a chunk
      # to take it from, so `to_arrow` (which needs a chunk) keeps working.
      chunks << @chunks.first.slice(0, 0) if chunks.empty? && !@chunks.empty?

      Series.new(@name, chunks, @dtype)
    end

    private def locate(index : Int) : Tuple(Arrow::ArrayBase, Int32)
      if index < 0 || index >= size
        raise IndexError.new(
          "index #{index} is outside series #{@name.inspect} of size #{size}"
        )
      end

      remaining = index.to_i64
      @chunks.each do |chunk|
        width = chunk.len.to_i64
        return {chunk, remaining.to_i32} if remaining < width

        remaining -= width
      end

      raise IndexError.new("index #{index} is outside series #{@name.inspect}")
    end

    private def ensure_numeric!(operation : String) : Nil
      return if @dtype.integer? || @dtype.floating?

      raise DtypeError.new(
        "#{operation} requires a numeric column; #{@name.inspect} is #{@dtype}"
      )
    end

    private def to_f64(value : Value) : Float64
      Values.to_f64(value)
    end
  end
end
