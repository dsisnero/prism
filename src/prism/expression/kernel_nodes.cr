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

    def require_temporal(operand : Expr, schema : Arrow::Schema) : Arrow::DataType
      dtype = decoded_dtype(operand.dtype(schema))
      return dtype if temporal?(dtype)

      raise DtypeError.new(
        "#{subject(operand)} must be a temporal column for a date part; it is #{dtype}"
      )
    end

    def require_rankable(operand : Expr, schema : Arrow::Schema) : Arrow::DataType
      dtype = decoded_dtype(operand.dtype(schema))
      # `Arrow.can_rank?` says yes to a decimal (its storage is a primitive) while
      # `Arrow.rank`'s dispatch has no branch for it and raises, so decimals are
      # excluded here and the inconsistency is filed as
      # `shard_issues/arrow-cr.5.md`.
      return dtype if Arrow.can_rank?(dtype) && !dtype.decimal?

      raise DtypeError.new(
        "#{subject(operand)} cannot be ranked (#{dtype}); " \
        "rank supports numeric, boolean, string and binary columns"
      )
    end

    private def temporal?(dtype : Arrow::DataType) : Bool
      case dtype.kind
      when .date32?, .date64?, .time32?, .time64?, .timestamp?,
           .interval?, .duration?
        true
      else
        false
      end
    end

    # `column "x"` for a bare column, the canonical key otherwise, so the error
    # names what the user wrote.
    private def subject(operand : Expr) : String
      operand.is_a?(Col) ? "column #{operand.name.inspect}" : operand.key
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
      KernelArgs.require_string(@operand, schema)
      Arrow::DataType.boolean
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @operand.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      haystack = KernelArgs.decode(Datums.array(ctx.evaluate(@operand), ctx))
      # The kernel takes a scalar so the needle is not materialized per row.
      needle = Arrow::Scalar(Arrow::ArrayBase).new(
        Arrow::StringArray.from_values([@needle]).as(Arrow::ArrayBase)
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
      KernelArgs.require_string(@operand, schema)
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
      KernelArgs.require_string(@operand, schema)
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @operand.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      array = KernelArgs.decode(Datums.array(ctx.evaluate(@operand), ctx))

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
      KernelArgs.require_string(@operand, schema)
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
      KernelArgs.require_temporal(@operand, schema)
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
  # Moves values `offset` rows (`shift` in Polars), leaving nulls where rows enter
  # or leave the window.
  #
  # The window is the *column's*, not the chunk's: `shift(1)` on the first row of a
  # chunk takes the last row of the previous chunk, so no value appears to enter
  # at a chunk boundary. Like `FillNullStrategy` this node reads beyond the chunk
  # in hand (see `Prism::EvalState`):
  #
  # - a positive offset streams: the carry is the last `offset` rows seen, so a
  #   chunk costs one concat and one `Arrow.shift` over `offset + chunk` rows;
  # - a negative offset borrows from rows that have not been read yet, so the
  #   operand's column is shifted once, cached by `key`, and each chunk is handed
  #   its slice.
  #
  # Outside a frame-wide verb there is no chunk position (a group slice, a sorted
  # batch) and the shift applies within that batch.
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

    # A row's shifted value is another row's, so this predicate cannot be handed
    # to a reader that sees a subset of the rows.
    def element_wise? : Bool
      false
    end

    def eval(ctx : EvalContext) : Datum
      state = ctx.state
      index = ctx.chunk_index
      if @offset < 0 && state && index
        if cached = state.cached_chunk(key, index)
          return cached
        end
      end

      array = Datums.array(ctx.evaluate(@operand), ctx)
      return array if @offset == 0
      return Arrow.shift(array, @offset) if state.nil? || index.nil?

      @offset > 0 ? shift_right(state, array) : shift_left(state, index, array)
    end

    # The rows an offset back live in the chunks already seen, so the carry keeps
    # the last `offset` of them. Handing the kernel `history + chunk` and taking
    # the chunk's slice back is what keeps the work bounded by `offset + chunk`
    # instead of growing with the frame: the leading nulls a shift inserts
    # displace exactly `history.len` rows, whatever those rows hold.
    private def shift_right(state : EvalState, chunk : Arrow::ArrayBase) : Arrow::ArrayBase
      history = state.carry(key)
      window = history ? Arrow.concat([history, chunk]) : chunk
      shifted = Arrow.shift(window, @offset)
      result = shifted.slice(window.len - chunk.len, chunk.len)

      state.carry(key, tail_of(window, history_limit))
      result
    end

    # A negative offset borrows from rows the verb has not evaluated yet, so no
    # carry can see them: the operand's column is shifted once and cached.
    private def shift_left(state : EvalState, index : Int32, chunk : Arrow::ArrayBase) : Arrow::ArrayBase
      column = state.chunks_of(@operand, index, chunk)
      shifted = Arrow.shift(EvalState.consolidate(column), @offset)
      slices = [] of Arrow::ArrayBase
      start = 0
      column.chunks.each do |part|
        slices << shifted.slice(start, part.len)
        start += part.len
      end

      state.store(key, slices)[index]
    end

    # A shift wider than `Int32` rows would need the whole frame as history
    # anyway, and a column cannot hold more rows than that in one buffer.
    private def history_limit : Int32
      @offset > Int32::MAX ? Int32::MAX : @offset.to_i32
    end

    private def tail_of(window : Arrow::ArrayBase, limit : Int32) : Arrow::ArrayBase
      return window if window.len <= limit

      window.slice(window.len - limit, limit)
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
  #
  # The rank is the *column's*: a value's rank depends on every other value, so
  # chunking must not show up in the answer. There is no carry to stream the way
  # a fill or a shift has (the neighbour is not `offset` rows away, it is
  # anywhere), so this is always the whole-column shape: the operand is evaluated
  # once for the frame, ranked by one `Arrow.rank`, and each chunk is handed its
  # slice (`Prism::EvalState`).
  #
  # Outside a frame-wide verb there is no chunk position (a group slice, a sorted
  # batch) and the rank applies within that batch.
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

    # A rank counts the rows around it, so it is not a row-local value.
    def element_wise? : Bool
      false
    end

    def eval(ctx : EvalContext) : Datum
      state = ctx.state
      index = ctx.chunk_index
      if state && index
        if cached = state.cached_chunk(key, index)
          return cached
        end
      end

      array = Datums.array(ctx.evaluate(@operand), ctx)
      return rank_array(array) if state.nil? || index.nil?

      column = state.chunks_of(@operand, index, array)
      ranked = rank_array(EvalState.consolidate(column))
      slices = [] of Arrow::ArrayBase
      start = 0
      column.chunks.each do |part|
        slices << ranked.slice(start, part.len)
        start += part.len
      end

      state.store(key, slices)[index]
    end

    private def rank_array(array : Arrow::ArrayBase) : Arrow::ArrayBase
      options = Arrow::SortOptions.new(@descending, false)
      Arrow::PrimitiveArray(UInt32).from_values(
        Arrow.rank(KernelArgs.decode(array), options)
      ).as(Arrow::ArrayBase)
    end

    def to_s(io : IO) : Nil
      io << key
    end
  end
end
