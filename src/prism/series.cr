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

    def null_count : Int64
      @chunks.sum(&.null_count.to_i64)
    end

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
    #
    # For a direction instead of a value — Polars' `fill_null(strategy=...)` —
    # see the `strategy:` overload below.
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

    # Carries the nearest valid value into null slots: the last one forward, or
    # the next one backward.
    #
    # This differs from `#fill_null(value)` in three ways, all of them Arrow's
    # kernel contract (`Arrow.fill_null_forward`/`fill_null_backward`):
    #
    # - it is column stateful, so the carry crosses chunk boundaries — a leading
    #   null in the second chunk borrows from the first;
    # - it never invents a value at the edges, so leading nulls survive
    #   `:forward` and trailing nulls survive `:backward` (and are why the
    #   column's nullability is unchanged);
    # - it dispatches on the dtype, so a dtype with no kernel (list, struct, map,
    #   union, run-end, dictionary) raises `Prism::DtypeError` naming the column
    #   instead of silently leaving the nulls in place. Cast or decode the column
    #   first.
    #
    # ```
    # readings["value"].fill_null(strategy: :forward)
    # ```
    def fill_null(*, strategy : FillStrategy | Symbol) : Series
      resolved = FillStrategy.from(strategy)
      # `logical_null_count`, so a dictionary (a code pointing at a null value) or
      # a run-end array (no top-level bitmap) is not skipped when it does have
      # holes — and stays unread when it does not.
      return self if @chunks.all? { |chunk| chunk.logical_null_count == 0 }

      chunked = Arrow::ChunkedArray.new(@chunks, @dtype)
      filled = begin
        case resolved
        when .forward?
          Arrow.fill_null_forward(chunked)
        else
          Arrow.fill_null_backward(chunked)
        end
      rescue error : Arrow::ArrowError
        # The kernel's message names the dtype but not which column, and a
        # frame-wide fill can be looking at dozens, so add the missing half.
        raise DtypeError.new(
          "cannot fill #{@name.inspect} (#{@dtype}) with strategy " \
          "#{resolved}: #{error.message}"
        )
      end

      # The kernel keeps one output chunk per input chunk, so the frame's
      # chunking (one batch per chunk) survives the fill.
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
      # Validate up front: an empty series has no chunk to fail on, and the
      # membership rule speaks in dtypes where the caller has a column name.
      begin
        Membership.target(@dtype, values.data_type)
      rescue error : DtypeError
        raise DtypeError.new("#{@name.inspect}: #{error.message}")
      end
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
    #
    # `overflowing: true` is Polars' `wrap_numerical`: a numeric value that does
    # not fit wraps (integers) or truncates/saturates (floats) instead of raising
    # or nulling, and never adds a null. A non-numeric pair follows `strict`.
    def cast(
      target : Arrow::DataType,
      *,
      strict : Bool = true,
      overflowing : Bool = false,
    ) : Series
      return self if target == @dtype

      wrap = overflowing && Coerce.overflowable?(@dtype, target)
      begin
        chunks = @chunks.map do |chunk|
          casted = if wrap
                     Arrow.cast_overflowing(chunk, target)
                   elsif strict
                     Coerce.cast_exact(chunk, target, "series #{@name.inspect}")
                   else
                     Coerce.cast(chunk, target)
                   end
          casted.as(Arrow::ArrayBase)
        end
      rescue error : DtypeError
        # A strict cast counts the values it loses in the slice it was given, so
        # a chunked column would report "2 of 2" for a six-row column. Re-ask the
        # question for the whole column, which is what the message is about.
        Coerce.cast_exact(to_arrow, target, "series #{@name.inspect}") if @chunks.size > 1
        raise error
      end

      Series.new(@name, chunks, target)
    end

    # --- arithmetic ------------------------------------------------------
    #
    # Every operator below is the expression one with a column underneath:
    # `series + 1` and `col("x") + 1` ask `Prism::Coerce` the same question and
    # call the same `Arrow` kernel, so the dtype, the null rule and the error
    # for an impossible pair cannot drift between the two surfaces. A pair that
    # has no arithmetic meaning (a string plus a string, a timestamp times a
    # timestamp) raises `Prism::DtypeError` naming the column before any chunk is
    # read. Nulls propagate; the checked kernels raise on overflow and on a zero
    # divisor, which is the behaviour `col(...) / ...` already has.
    #
    # The result keeps this column's name. Series-to-series arithmetic requires
    # equal lengths and combines rows even when the two chunkings differ.

    def +(other : Series) : Series
      arithmetic(BinaryOp::Add, other)
    end

    def +(other : LiteralInput) : Series
      arithmetic(BinaryOp::Add, other)
    end

    def -(other : Series) : Series
      arithmetic(BinaryOp::Sub, other)
    end

    def -(other : LiteralInput) : Series
      arithmetic(BinaryOp::Sub, other)
    end

    def *(other : Series) : Series
      arithmetic(BinaryOp::Mul, other)
    end

    def *(other : LiteralInput) : Series
      arithmetic(BinaryOp::Mul, other)
    end

    def /(other : Series) : Series
      arithmetic(BinaryOp::Div, other)
    end

    def /(other : LiteralInput) : Series
      arithmetic(BinaryOp::Div, other)
    end

    def %(other : Series) : Series
      arithmetic(BinaryOp::Rem, other)
    end

    def %(other : LiteralInput) : Series
      arithmetic(BinaryOp::Rem, other)
    end

    # Element-wise negation, mirroring `-col("x")`: numeric and duration columns
    # only, and a decimal or duration keeps its dtype.
    def - : Series
      unless @dtype.numeric? || @dtype.kind.duration?
        raise DtypeError.new(
          "#{@name.inspect}: cannot negate #{@dtype}; negation needs a numeric " \
          "or duration column"
        )
      end

      chunks = @chunks.map { |chunk| Arrow.neg(chunk).as(Arrow::ArrayBase) }
      Series.new(@name, chunks, @dtype)
    end

    private def arithmetic(op : BinaryOp, other : Series) : Series
      unless other.size == size
        raise ArgumentError.new(
          "#{@name.inspect}: cannot #{op.key_name} #{size} rows and #{other.size}"
        )
      end

      plan = arithmetic_plan(op, other.dtype, other_literal: false)
      # Two empty series can disagree on chunk shape (no chunks vs one empty
      # chunk); there is nothing to combine either way.
      return Series.new(@name, [] of Arrow::ArrayBase, plan.result) if size == 0

      Series.new(@name, arithmetic_chunks(op, other, plan), plan.result)
    end

    private def arithmetic(op : BinaryOp, other : LiteralInput) : Series
      literal = literal_array(other)
      plan = arithmetic_plan(op, literal.data_type, other_literal: true)
      scalar = Coerce.cast(Arrow::Scalar(Arrow::ArrayBase).new(literal), plan.right)

      chunks = @chunks.map do |chunk|
        Kernels.apply_op(op, operand(chunk, plan.left), scalar)
      end

      Series.new(@name, chunks, plan.result)
    end

    # Chunk pairs for an arithmetic kernel. Series with identical chunking are
    # used as they are; anything else is consolidated first, so a series whose
    # chunk boundaries differ still combines row for row.
    private def arithmetic_chunks(
      op : BinaryOp,
      other : Series,
      plan : Coerce::ArithmeticPlan,
    ) : Array(Arrow::ArrayBase)
      if same_chunking?(other)
        @chunks.zip(other.chunks).map do |(left, right)|
          Kernels.apply_op(op, operand(left, plan.left), operand(right, plan.right))
        end
      else
        left = operand(to_arrow, plan.left)
        right = operand(other.to_arrow, plan.right)
        [Kernels.apply_op(op, left, right)]
      end
    end

    private def operand(array : Arrow::ArrayBase, target : Arrow::DataType) : Arrow::ArrayBase
      return array if array.data_type == target

      Coerce.cast(array, target).as(Arrow::ArrayBase)
    end

    # The shared rule, with this column named if it refuses the pair.
    private def arithmetic_plan(
      op : BinaryOp,
      other_dtype : Arrow::DataType,
      other_literal : Bool,
    ) : Coerce::ArithmeticPlan
      Coerce.arithmetic_plan(op, @dtype, other_dtype, false, other_literal)
    rescue error : DtypeError
      raise DtypeError.new("#{@name.inspect}: #{error.message}")
    end

    # Element-wise comparisons, producing a boolean series.
    #
    # `==`, `!=`, `<`, `<=`, `>`, `>=` accept another series or a scalar. Two
    # series unify to a lossless common dtype, exactly as `col("a") == col("b")`
    # does (`Int32` against `Int64` compares in `Int64`, `Utf8` against
    # `LargeUtf8` in `LargeUtf8`, decimals at the wider scale), and must have the
    # same length; a scalar comparison coerces through
    # `Prism::Coerce.with_literal`, so `series > 10` casts `10` to the column's
    # dtype when that is lossless and widens both sides otherwise — the same rule
    # expressions follow (§8.2). An integer literal the adopted dtype cannot hold
    # folds to a constant mask (the expression path's answer), rather than being
    # nulled by the cast. Comparing a numeric series with a string, or comparing
    # nested values, raises `Prism::DtypeError` naming the series.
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

    # Number of distinct values, with null counted as one value (Polars'
    # contract, so `n_unique == unique.size`). An empty column has none, which
    # also covers a series with no chunks at all.
    def n_unique : Int64
      return 0_i64 if empty?

      Aggregates.count_distinct(to_arrow, @name)
    end

    # Rows ordered by value: `NULLS LAST` unless `nulls: :first`, sorted
    # ascending unless `order: :desc` — the keywords `DataFrame#sort_by` takes.
    #
    # The order is `Prism::SortEngine`'s, the same one `sort_by` and `group_by`
    # use, so a column and a one-column frame sort identically for every dtype
    # the engine handles (nested and dictionary columns included). Sorting is
    # global, so the result is one chunk, like `DataFrame#sort_by`.
    def sort(*, order : Symbol = :asc, nulls : Symbol = :last) : Series
      return self if size <= 1

      array = to_arrow
      options = Arrow::SortOptions.new(order == :desc, nulls == :first)
      indices = SortEngine.indices([Arrow::SortColumn.new(array, options)])

      Series.new(@name, [Arrow.take(array, indices)] of Arrow::ArrayBase, @dtype)
    end

    # `length` rows starting at `offset`, clamped to the available rows; the
    # series half of `DataFrame#slice`. A window inside one chunk stays a view of
    # that chunk, and a window past the end is an empty series.
    def slice(offset : Int, length : Int) : Series
      raise ArgumentError.new("offset must be >= 0 (got #{offset})") if offset < 0
      raise ArgumentError.new("length must be >= 0 (got #{length})") if length < 0

      selected = [] of Arrow::ArrayBase
      position = 0_i64
      remaining = length.to_i64

      @chunks.each do |chunk|
        break if remaining <= 0

        width = chunk.len.to_i64
        next_position = position + width

        if next_position <= offset
          position = next_position
          next
        end

        start = Math.max(offset.to_i64 - position, 0_i64)
        take = Math.min(width - start, remaining)
        if take > 0
          selected << chunk.slice(start.to_i32, take.to_i32)
          remaining -= take
        end

        position = next_position
      end

      Series.new(@name, selected, @dtype)
    end

    # First `n` rows. Returns `self` when `n` covers the whole column.
    def head(n : Int) : Series
      raise ArgumentError.new("n must be >= 0 (got #{n})") if n < 0
      return self if n >= size

      slice(0, n)
    end

    # Last `n` rows. Returns `self` when `n` covers the whole column.
    def tail(n : Int) : Series
      raise ArgumentError.new("n must be >= 0 (got #{n})") if n < 0
      return self if n >= size

      slice((size - n.to_i64).to_i, n)
    end

    # Edge: returns the column as one Arrow array, concatenating chunks.
    #
    # A single-chunk series returns its chunk without copying; multi-chunk
    # concatenation is the one place this type allocates. Aggregates do not use
    # this path. A series with no chunks — every column of a frame built from a
    # schema alone — answers an empty array of its dtype, so it behaves like the
    # zero-row column it is instead of raising.
    def to_arrow : Arrow::ArrayBase
      return Arrow.make_array(Arrow::ArrayData.new_empty(@dtype)) if @chunks.empty?
      return @chunks.first if @chunks.size == 1

      Arrow.concat(@chunks)
    end

    # Sum of the non-null values, reduced chunk-by-chunk.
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

    # Variance of the non-null values, or `nil` when there are too few.
    #
    # This is Polars' `Series.var(ddof=1)` — the sample variance by default, the
    # population variance with `ddof: 0` — and the same one-pass Welford kernel
    # the expression aggregate uses (`Arrow.variance`). The kernel takes a
    # `ChunkedArray` and merges the per-chunk moments, so the column is never
    # consolidated. Nulls are skipped and `nil` comes back when
    # `count <= ddof`.
    #
    # Raises `Prism::DtypeError` naming the column when it is not numeric (or
    # boolean, which the kernel widens).
    def variance(ddof : Int32 = 1) : Float64?
      ensure_statistical!("variance")
      Aggregates.variance(@chunks, @dtype, ddof)
    end

    # Square root of `#variance`, from the same kernel (`Arrow.stddev`).
    def std(ddof : Int32 = 1) : Float64?
      ensure_statistical!("std")
      Aggregates.standard_deviation(@chunks, @dtype, ddof)
    end

    # Median of the non-null values, averaging the middle two when even.
    #
    # A median is global, so unlike `#sum`/`#mean`/`#variance` this one
    # consolidates the column (one sort, the same path the expression aggregate
    # uses). `nil` when there are no values. Raises `Prism::DtypeError` naming
    # the column when it is not numeric.
    def median : Float64?
      unless @dtype.numeric?
        raise DtypeError.new(
          "#{@name.inspect}: median requires a numeric column; it is #{@dtype}"
        )
      end
      return nil if size == 0

      Aggregates.median(to_arrow)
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
                   in .sum? then current + partial
                   in .min? then Math.min(current, partial)
                   in .max? then Math.max(current, partial)
                   end
                 else
                   partial
                 end
      end
      result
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

    # Chunk pairs for an element-wise operation. Series whose chunks line up are
    # used as they are; anything else is consolidated first, so two series with
    # the same row count but different chunk boundaries still compare row for
    # row.
    private def comparable_chunks(other : Series) : Array(Tuple(Arrow::ArrayBase, Arrow::ArrayBase))
      if same_chunking?(other)
        @chunks.zip(other.chunks).map { |(left, right)| {left, right} }
      else
        [{to_arrow, other.to_arrow}]
      end
    end

    # Whether both series have the same number of chunks of the same widths.
    private def same_chunking?(other : Series) : Bool
      return false unless @chunks.size == other.chunks.size

      @chunks.each_with_index.all? do |chunk, index|
        chunk.len == other.chunks[index].len
      end
    end

    # Series-versus-series comparison: both sides must already agree.
    private def compare(op : BinaryOp, other : Series) : Series
      unless other.size == size
        raise ArgumentError.new(
          "#{@name.inspect}: cannot compare #{size} rows with #{other.size}"
        )
      end

      # The expression's rule: unify to a lossless common dtype, not "the dtypes
      # must be equal" (which is what the first implementation asked).
      target = begin
        Coerce.combine_dtype(@dtype, other.dtype, false, false)
      rescue error : DtypeError
        raise DtypeError.new("#{@name.inspect}: #{error.message}")
      end
      if target.nested?
        raise DtypeError.new(
          "#{@name.inspect}: cannot compare #{target} values with #{other.name.inspect}; " \
          "compare a field of the value instead"
        )
      end

      chunks = if size == 0
                 # Two empty series can disagree on chunk shape (no chunks vs
                 # one empty chunk); there is nothing to compare either way.
                 [] of Arrow::ArrayBase
               else
                 comparable_chunks(other).map do |(left, right)|
                   Kernels.apply_op(op, operand(left, target), operand(right, target))
                 end
               end

      Series.new(@name, chunks, Arrow::DataType.boolean)
    end

    # Series-versus-scalar comparison, coerced by the same rule expressions use.
    private def compare(op : BinaryOp, other : LiteralInput) : Series
      array = literal_array(other)
      target = begin
        Coerce.with_literal(@dtype, array.data_type)
      rescue error : DtypeError
        # The coercion cannot see the column, so name it here (the series-vs-
        # series path above does the same).
        raise DtypeError.new("#{@name.inspect}: #{error.message}")
      end

      # An integer literal the adopted dtype cannot hold would be nulled by the
      # cast, so fold to the constant the expression path answers: `col("i32") >
      # 9e9` is false on every row, not null.
      if range = Coerce.integer_range(target)
        if number = literal_integer(array)
          minimum, maximum = range
          if number < minimum || number > maximum
            return constant_comparison(op, above: number > maximum)
          end
        end
      end

      scalar = Coerce.cast(Arrow::Scalar(Arrow::ArrayBase).new(array), target)

      chunks = @chunks.map do |chunk|
        column = chunk.data_type == target ? chunk : Arrow.cast(chunk, target)
        Kernels.apply_op(op, column, scalar)
      end

      Series.new(@name, chunks, Arrow::DataType.boolean)
    end

    # The value of an integer literal array, widened so `UInt64` fits too.
    private def literal_integer(array : Arrow::ArrayBase) : Int128?
      case array.data_type.kind
      when .int64?                       then array.as(Arrow::PrimitiveArray(Int64)).value(0).to_i128
      when Arrow::DataType::Kind::UInt64 then array.as(Arrow::PrimitiveArray(UInt64)).value(0).to_i128
      end
    end

    # The constant a comparison folds to when the literal is outside the
    # operand's range: null where the operand is null, the answer elsewhere.
    private def constant_comparison(op : BinaryOp, *, above : Bool) : Series
      # The same table `Binary#fold_out_of_range` uses: a literal above the
      # operand's range makes `column < literal` true and `column > literal` false.
      constant = case op
                 when .lt?, .lt_eq? then above
                 when .gt?, .gt_eq? then !above
                 when .eq?          then false
                 else                    true
                 end

      chunks = @chunks.map do |chunk|
        values = Arrow::BooleanArray.from_values(Array(Bool).new(chunk.len, constant))
        Arrow.nullif(values, Arrow.is_null(chunk)).as(Arrow::ArrayBase)
      end

      Series.new(@name, chunks, Arrow::DataType.boolean)
    end

    # Normalizes a scalar the way `Prism.lit` does, so a comparison does not
    # depend on the width Crystal inferred for the literal.
    private def literal_array(value : LiteralInput) : Arrow::ArrayBase
      normalized = case value
                   when Int8, Int16, Int32, Int64, Int128      then value.to_i64
                   when UInt8, UInt16, UInt32, UInt64, UInt128 then value.to_u64
                   when Float32, Float64                       then value.to_f64
                   else                                             value
                   end

      Literals.array(normalized)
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

    # The statistical kernels take the numeric widths, the decimals, and (after
    # widening) booleans and `Float16`, which is the set the expression
    # aggregate has always accepted.
    private def ensure_statistical!(operation : String) : Nil
      return if @dtype.numeric? || @dtype.kind.boolean?

      raise DtypeError.new(
        "#{@name.inspect}: #{operation} requires a numeric or boolean column; " \
        "it is #{@dtype}"
      )
    end

    private def to_f64(value : Value) : Float64
      Values.to_f64(value)
    end
  end
end
