module Prism
  # Expressions that wrap kernels `arrow-cr` already ships.
  #
  # The rule from the plan is "keep data in Arrow buffers, materialize only at
  # edges", so none of these loops over rows in Crystal: each node's `eval`
  # forwards one chunk to one `Arrow.*` kernel, which is where null slots,
  # dictionary/run-end/view dispatch and offsets are already handled. What the
  # nodes add is the expression contract — a `key`, a `dtype` computed before any
  # data is read, and `nullable?` — so a plan can be built and typed without
  # touching a buffer.
  #
  # Naming follows Polars: `str.len_bytes()` is `str_length`, `str.contains` is
  # `str_contains`, `str.slice` is `str_slice`, `dt.year()` is `.year`, and
  # `shift`/`diff`/`rank` keep their names. See `docs/polars-parity.md`.
  module KernelArgs
    extend self

    # A dictionary column goes through its values, the rule every keyed verb,
    # `is_in` and the aggregations already follow: two dictionaries can map one
    # code to different values, so only the decoded dtype means anything here.
    def decode(array : Arrow::ArrayBase) : Arrow::ArrayBase
      value_type = array.data_type.value
      return array unless array.data_type.kind.dictionary? && value_type

      Arrow.cast(array, value_type)
    end

    def decoded_dtype(dtype : Arrow::DataType) : Arrow::DataType
      return dtype unless dtype.kind.dictionary?

      dtype.value || dtype
    end

    # The operand's dtype (decoded), or a `DtypeError` naming it.
    def require_string(operand : Expr, schema : Arrow::Schema) : Arrow::DataType
      dtype = decoded_dtype(operand.dtype(schema))
      return dtype if dtype.string? || dtype.binary?

      raise DtypeError.new(
        "#{subject(operand)} must be a string or binary column for a string " \
        "operation; it is #{dtype}"
      )
    end

    def require_rankable(operand : Expr, schema : Arrow::Schema) : Arrow::DataType
      dtype = decoded_dtype(operand.dtype(schema))
      # Decimals are rankable: `Arrow.rank` orders their storage integer, and a
      # column has one scale, so that order is the logical order (Polars ranks
      # decimals by value the same way). `Arrow.can_rank?` and `Arrow.rank` agree
      # since `shard_issues/arrow-cr.done.5.md`.
      return dtype if Arrow.can_rank?(dtype)

      raise DtypeError.new(
        "#{subject(operand)} cannot be ranked (#{dtype}); " \
        "rank supports numeric, boolean, string and binary columns"
      )
    end

    # The dtype a substring predicate runs on.
    #
    # `arrow-cr`'s LIKE kernels cover the variable-length string and binary
    # layouts; `FixedSizeBinary` is binary but has no arm there, so it is
    # refused here with the column named instead of failing inside the kernel.
    def require_like(operand : Expr, schema : Arrow::Schema) : Arrow::DataType
      dtype = require_string(operand, schema)
      case dtype.kind
      when .utf8?, .large_utf8?, .utf8_view?,
           .binary?, .large_binary?, .binary_view?
        dtype
      else
        raise DtypeError.new(
          "#{subject(operand)} must be a variable-length string or binary " \
          "column for a substring predicate; it is #{dtype}"
        )
      end
    end

    # The needle encoded in the haystack's own layout.
    #
    # The LIKE kernels require identical data types (`LargeUtf8 contains Utf8`
    # is refused), so a `Utf8` needle only works against a `Utf8` column; the
    # literal has to match the operand instead of always being built as `Utf8`.
    def needle(text : String, dtype : Arrow::DataType) : Arrow::ArrayBase
      bytes = text.to_slice
      case dtype.kind
      when .utf8?         then Arrow::StringArray.from_values([text]).as(Arrow::ArrayBase)
      when .large_utf8?   then Arrow::LargeStringArray.from_values([text]).as(Arrow::ArrayBase)
      when .utf8_view?    then Arrow::StringViewArray.from_values([text]).as(Arrow::ArrayBase)
      when .binary?       then Arrow::BinaryArray.from_values([bytes]).as(Arrow::ArrayBase)
      when .large_binary? then Arrow::LargeBinaryArray.from_values([bytes]).as(Arrow::ArrayBase)
      else                     Arrow::BinaryViewArray.from_values([bytes]).as(Arrow::ArrayBase)
      end
    end

    # The dtype a case/trim transform produces.
    #
    # The kernels cover `Utf8` and `LargeUtf8`. A `Utf8View` column is cast to
    # `Utf8` first (lossless, and the result is `Utf8`), while a binary layout is
    # refused: upper-casing bytes is not a string operation, and the kernel says
    # "not implemented" without naming the column.
    def transform_dtype(operand : Expr, schema : Arrow::Schema) : Arrow::DataType
      dtype = decoded_dtype(operand.dtype(schema))
      case dtype.kind
      when .utf8?       then Arrow::DataType.utf8
      when .large_utf8? then Arrow::DataType.large_utf8
      when .utf8_view?  then Arrow::DataType.utf8
      else
        raise DtypeError.new(
          "#{subject(operand)} must be a UTF-8 string column for a case or " \
          "whitespace transform; it is #{dtype}"
        )
      end
    end

    # The operand in one of the two layouts the transform kernels implement.
    def transform_array(array : Arrow::ArrayBase) : Arrow::ArrayBase
      return array unless array.data_type.kind.utf8_view?

      Arrow.cast(array, Arrow::DataType.utf8)
    end

    # The dtype a regular-expression match runs on.
    #
    # The kernel reads values through its string accessor, which has no binary
    # arm (`ArgumentError: unreachable string type`); refuse those with the
    # column named.
    def require_regex(operand : Expr, schema : Arrow::Schema) : Arrow::DataType
      dtype = decoded_dtype(operand.dtype(schema))
      case dtype.kind
      when .utf8?, .large_utf8?, .utf8_view?
        dtype
      else
        raise DtypeError.new(
          "#{subject(operand)} must be a UTF-8 string column for a regular " \
          "expression; it is #{dtype}"
        )
      end
    end

    # The operand dtype, refusing a calendar part the layout does not have.
    #
    # The table is the kernel's own (`Arrow.date_part`): a date and a timestamp
    # answer every part, a time answers the clock parts, a duration the clock
    # parts plus week/day, a `YearMonth` interval year/month, a `DayTime` or
    # `MonthDayNano` interval the clock parts plus week/day. Anything else is
    # refused here rather than as `Compute error: Year does not support: …`.
    def require_part(
      operand : Expr,
      schema : Arrow::Schema,
      part : Arrow::DatePart,
    ) : Arrow::DataType
      dtype = decoded_dtype(operand.dtype(schema))
      return dtype if part_supported?(dtype, part)

      raise DtypeError.new(
        "#{subject(operand)} has no #{part.to_s.downcase} part (#{dtype})"
      )
    end

    private def part_supported?(dtype : Arrow::DataType, part : Arrow::DatePart) : Bool
      case dtype.kind
      when .date32?, .date64?, .timestamp?
        true
      when .time32?, .time64?
        clock_part?(part)
      when .duration?
        clock_part?(part) || part.week? || part.day?
      when .interval?
        interval_part?(dtype.interval_unit, part)
      else
        false
      end
    end

    private def interval_part?(unit : Arrow::IntervalUnit?, part : Arrow::DatePart) : Bool
      case unit
      when Arrow::IntervalUnit::YearMonth
        part.year? || part.month?
      when Arrow::IntervalUnit::DayTime
        clock_part?(part) || part.week? || part.day?
      when Arrow::IntervalUnit::MonthDayNano
        part.year? || part.month? || clock_part?(part) || part.week? || part.day?
      else
        false
      end
    end

    private def clock_part?(part : Arrow::DatePart) : Bool
      part.hour? || part.minute? || part.second? ||
        part.millisecond? || part.microsecond? || part.nanosecond?
    end

    # `column "x"` for a bare column, the canonical key otherwise, so the error
    # names what the user wrote.
    private def subject(operand : Expr) : String
      operand.error_subject
    end
  end

  # Byte length of a string or binary value (`str.len_bytes()` in Polars).
  #
  # Bytes rather than characters, which is what the kernel counts: `"héllo"` is
  # 6 bytes and 5 characters, and a byte offset is what `str_slice` takes.
  class StrLength < Expr
    getter operand : Expr

    def initialize(@operand : Expr)
    end

    def key : String
      "str_length(#{@operand.key})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      dtype = KernelArgs.require_string(@operand, schema)
      case dtype.kind
      when .large_utf8?, .large_binary? then Arrow::DataType.int64
      else                                   Arrow::DataType.int32
      end
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @operand.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      Arrow.length(KernelArgs.decode(Datums.array(ctx.evaluate(@operand), ctx)))
    end

    def to_s(io : IO) : Nil
      io << key
    end
  end

  # The three substring predicates `arrow-string` exposes as one kernel.
  enum StrPredicateKind
    Contains
    StartsWith
    EndsWith

    def key_name : String
      case self
      in .contains?    then "str_contains"
      in .starts_with? then "str_starts_with"
      in .ends_with?   then "str_ends_with"
      end
    end
  end

  # `str_contains` / `str_starts_with` / `str_ends_with` with a constant needle.
  class StrPredicate < Expr
    getter kind : StrPredicateKind
    getter operand : Expr
    getter needle : String

    def initialize(@kind : StrPredicateKind, @operand : Expr, @needle : String)
    end

    def key : String
      "#{@kind.key_name}(#{@operand.key},#{@needle.inspect})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      KernelArgs.require_like(@operand, schema)
      Arrow::DataType.boolean
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @operand.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      haystack = KernelArgs.decode(Datums.array(ctx.evaluate(@operand), ctx))
      # The kernel takes a scalar so the needle is not materialized per row, and
      # it requires the needle's layout to match the haystack's.
      needle = Arrow::Scalar(Arrow::ArrayBase).new(
        KernelArgs.needle(@needle, haystack.data_type)
      )

      case @kind
      in .contains?    then Arrow.contains(haystack, needle)
      in .starts_with? then Arrow.starts_with(haystack, needle)
      in .ends_with?   then Arrow.ends_with(haystack, needle)
      end
    end

    def to_s(io : IO) : Nil
      io << key
    end
  end

  # Byte slice of a string or binary value (`str.slice` in Polars).
  #
  # `length` of `nil` means "to the end". Offsets are bytes and may be negative
  # (counted from the end), which is the kernel's rule.
  class StrSlice < Expr
    getter operand : Expr
    getter offset : Int64
    getter length : Int64?

    def initialize(@operand : Expr, @offset : Int64, @length : Int64?)
    end

    def key : String
      "str_slice(#{@operand.key},#{@offset},#{@length || "end"})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      dtype = KernelArgs.require_string(@operand, schema)
      ensure_length
      return dtype unless dtype.kind.fixed_size_binary?

      # `Arrow.substring` narrows a fixed-width value to the window it returns,
      # so the result width follows the offsets instead of the operand's: a
      # `FixedSizeBinary(2)` sliced to one byte is a `FixedSizeBinary(1)`.
      width = (dtype.byte_width || 0).to_i64
      start = if @offset > 0
                Math.min(@offset, width)
              elsif @offset == 0
                0_i64
              else
                Math.max(width + @offset, 0_i64)
              end
      length = if wanted = @length
                 Math.min(wanted, width - start)
               else
                 width - start
               end
      Arrow::DataType.fixed_size_binary(length)
    end

    # Every layout's kernel raises a bare `ArgumentError` for a negative count;
    # a constant length can be refused here with the column named.
    private def ensure_length : Nil
      return unless length = @length
      return if length >= 0

      raise DtypeError.new(
        "#{@operand.error_subject} cannot be sliced to a negative length; " \
        "it is #{length}"
      )
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @operand.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      Arrow.substring(
        KernelArgs.decode(Datums.array(ctx.evaluate(@operand), ctx)),
        @offset,
        @length,
      )
    end

    def to_s(io : IO) : Nil
      io << key
    end
  end

  # Case and whitespace transforms (`str.to_uppercase()` and `str.strip_chars()`).
  #
  # The UTF-8 kernels, not the ASCII ones: Polars' default is Unicode-aware too
  # (`ascii_only=True` is the opt-in there), and an ASCII transform would silently
  # leave "héllo" unchanged.
  enum StrTransformKind
    Upper
    Lower
    Trim
    TrimStart
    TrimEnd

    def key_name : String
      case self
      in .upper?      then "str_upper"
      in .lower?      then "str_lower"
      in .trim?       then "str_trim"
      in .trim_start? then "str_trim_start"
      in .trim_end?   then "str_trim_end"
      end
    end
  end

  class StrTransform < Expr
    getter kind : StrTransformKind
    getter operand : Expr

    def initialize(@kind : StrTransformKind, @operand : Expr)
    end

    def key : String
      "#{@kind.key_name}(#{@operand.key})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      KernelArgs.transform_dtype(@operand, schema)
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @operand.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      array = KernelArgs.transform_array(
        KernelArgs.decode(Datums.array(ctx.evaluate(@operand), ctx))
      )

      case @kind
      in .upper?      then Arrow.utf8_upper(array)
      in .lower?      then Arrow.utf8_lower(array)
      in .trim?       then Arrow.utf8_trim_whitespace(array)
      in .trim_start? then Arrow.utf8_ltrim_whitespace(array)
      in .trim_end?   then Arrow.utf8_rtrim_whitespace(array)
      end
    end

    def to_s(io : IO) : Nil
      io << key
    end
  end

  # Regular-expression match against a constant pattern (`str.contains` with a
  # pattern, in Polars; `matches` here so a literal `str_contains` stays literal).
  class RegexMatch < Expr
    getter operand : Expr
    getter pattern : String

    def initialize(@operand : Expr, @pattern : String)
    end

    def key : String
      "matches(#{@operand.key},#{@pattern.inspect})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      KernelArgs.require_regex(@operand, schema)
      Arrow::DataType.boolean
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @operand.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      Arrow.regexp_is_match_scalar(
        KernelArgs.decode(Datums.array(ctx.evaluate(@operand), ctx)),
        @pattern,
      )
    end

    def to_s(io : IO) : Nil
      io << key
    end
  end

  # One calendar part of a temporal column (`dt.year()` and friends in Polars).
  #
  # Every part is the same kernel with a different `Arrow::DatePart`, so the
  # dtype is always `Int32` and the null slots follow the operand.
  class TemporalPart < Expr
    getter operand : Expr
    getter part : Arrow::DatePart

    def initialize(@operand : Expr, @part : Arrow::DatePart)
    end

    def key : String
      "date_part(#{@operand.key},#{@part.to_s.downcase})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      KernelArgs.require_part(@operand, schema, @part)
      Arrow::DataType.int32
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @operand.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      Arrow.date_part(KernelArgs.decode(Datums.array(ctx.evaluate(@operand), ctx)), @part)
    end

    def to_s(io : IO) : Nil
      io << key
    end
  end

  # Moves values `offset` rows forward (or back, for a negative offset), leaving
  # nulls where rows enter or leave the window.
  class Shift < Expr
    getter operand : Expr
    getter offset : Int64

    def initialize(@operand : Expr, @offset : Int64)
    end

    def key : String
      "shift(#{@operand.key},#{@offset})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      @operand.dtype(schema)
    end

    # A non-zero shift opens a gap at the boundary, so the column is nullable
    # even when every input value is present; a shift of zero changes nothing.
    def nullable?(schema : Arrow::Schema) : Bool
      @offset != 0 || @operand.nullable?(schema)
    end

    # `shift` reaches across rows, so it needs the whole column (see
    # `Expr#column_level?`).
    def column_level? : Bool
      true
    end

    def eval(ctx : EvalContext) : Datum
      Arrow.shift(Datums.array(ctx.evaluate(@operand), ctx), @offset)
    end

    def to_s(io : IO) : Nil
      io << key
    end
  end

  # Rank of each row's value in sorted order (`rank` in Polars).
  #
  # Ties share the highest of their ranks and leave gaps, nulls take the last
  # rank (the kernel's `nulls_first: false`), and every row gets a rank — so the
  # column is never null whatever the operand's nullability.
  class Rank < Expr
    getter operand : Expr
    getter? descending : Bool

    def initialize(@operand : Expr, @descending : Bool = false)
    end

    def key : String
      "rank(#{@operand.key}#{@descending ? ",desc" : ""})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      KernelArgs.require_rankable(@operand, schema)
      Arrow::DataType.uint32
    end

    def nullable?(schema : Arrow::Schema) : Bool
      false
    end

    # A rank orders the whole column, so it needs one batch (see
    # `Expr#column_level?`).
    def column_level? : Bool
      true
    end

    def eval(ctx : EvalContext) : Datum
      array = KernelArgs.decode(Datums.array(ctx.evaluate(@operand), ctx))
      options = Arrow::SortOptions.new(@descending, false)
      Arrow::PrimitiveArray(UInt32).from_values(
        Arrow.rank(array, options)
      ).as(Arrow::ArrayBase)
    end

    def to_s(io : IO) : Nil
      io << key
    end
  end

  # Carries the nearest valid value into each null (`fill_null(strategy:)` in
  # Polars).
  #
  # The carry crosses the whole column, so this node is column-level: the
  # verbs consolidate a chunked frame before evaluating it (see
  # `Expr#column_level?`). That is what lets the expression form exist at all —
  # the frame verbs in `Prism::FillStrategy` predate the column-level machinery.
  #
  # Nullability is the operand's: a leading null under `:forward`, or a
  # trailing one under `:backward`, survives the fill, and which one survives is
  # data rather than schema.
  class StrategyFill < Expr
    getter operand : Expr
    getter strategy : FillStrategy

    def initialize(@operand : Expr, @strategy : FillStrategy)
    end

    def key : String
      "fill_strategy(#{@operand.key},#{@strategy.label})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      @operand.dtype(schema)
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @operand.nullable?(schema)
    end

    # The carry reads rows across chunk boundaries (see `Expr#column_level?`).
    def column_level? : Bool
      true
    end

    def eval(ctx : EvalContext) : Datum
      array = Datums.array(ctx.evaluate(@operand), ctx)
      # A hole-free column needs no kernel, and skipping it means a nested or
      # dictionary column without nulls costs nothing (the frame verb's rule).
      return array if array.logical_null_count == 0

      chunked = Arrow::ChunkedArray.new([array], array.data_type)
      filled = begin
        case @strategy
        when .forward? then Arrow.fill_null_forward(chunked)
        else                Arrow.fill_null_backward(chunked)
        end
      rescue error : Arrow::ArrowError
        # The kernel's message names the dtype but not where it came from.
        raise DtypeError.new(
          "cannot fill #{@operand.error_subject} (#{array.data_type}) with " \
          "strategy #{@strategy}: #{error.message}"
        )
      end

      filled.chunks.first? || array
    end

    def to_s(io : IO) : Nil
      io << key
    end
  end
end
