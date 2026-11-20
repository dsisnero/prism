module Prism
  # A column reference.
  class Col < Expr
    getter name : String

    def initialize(@name : String)
    end

    def key : String
      "col:#{@name}"
    end

    def columns : Array(String)
      [@name]
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      field = schema.fields.find_field(@name)
      return field.data_type if field

      raise ColumnNotFound.new(@name, schema.fields.map(&.name))
    end

    def nullable?(schema : Arrow::Schema) : Bool
      field = schema.fields.find_field(@name)
      return field.nullable? if field

      raise ColumnNotFound.new(@name, schema.fields.map(&.name))
    end

    def eval(ctx : EvalContext) : Datum
      ctx.column(@name)
    end

    def to_s(io : IO) : Nil
      io << key
    end
  end

  # A constant, evaluated as a length-1 array the kernels broadcast.
  class Lit < Expr
    getter value : LiteralValue

    def initialize(@value : LiteralValue)
    end

    def key : String
      "lit:#{@value.inspect}"
    end

    def literal? : Bool
      true
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      Literals.dtype_of(@value)
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @value.nil?
    end

    def eval(ctx : EvalContext) : Datum
      Arrow::Scalar(Arrow::ArrayBase).new(Literals.array(@value))
    end

    def to_s(io : IO) : Nil
      io << key
    end
  end

  # Binary operations. Arithmetic and comparison run through `Prism::Coerce`;
  # boolean operations require boolean operands.
  enum BinaryOp
    Add
    Sub
    Mul
    Div
    Rem
    Eq
    Neq
    Lt
    LtEq
    Gt
    GtEq
    And
    Or

    def key_name : String
      case self
      in .add?   then "add"
      in .sub?   then "sub"
      in .mul?   then "mul"
      in .div?   then "div"
      in .rem?   then "rem"
      in .eq?    then "eq"
      in .neq?   then "neq"
      in .lt?    then "lt"
      in .lt_eq? then "lt_eq"
      in .gt?    then "gt"
      in .gt_eq? then "gt_eq"
      in .and?   then "and"
      in .or?    then "or"
      end
    end

    def comparison? : Bool
      eq? || neq? || lt? || lt_eq? || gt? || gt_eq?
    end

    def boolean? : Bool
      and? || or?
    end
  end

  # A binary operation over two expressions.
  class Binary < Expr
    getter op : BinaryOp
    getter left : Expr
    getter right : Expr

    def initialize(@op : BinaryOp, @left : Expr, @right : Expr)
    end

    def key : String
      "#{@op.key_name}(#{@left.key},#{@right.key})"
    end

    def columns : Array(String)
      (@left.columns + @right.columns).uniq
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      if @op.boolean?
        require_boolean(@left, schema)
        require_boolean(@right, schema)
        Arrow::DataType.boolean
      elsif @op.comparison?
        Coerce.target(@left, @right, schema)
        Arrow::DataType.boolean
      elsif operands = Coerce.arithmetic_operands(@left, @right, schema)
        Coerce.arithmetic_dtype(@op, operands)
      else
        Coerce.target(@left, @right, schema)
      end
    end

    def children : Array(Expr)
      [@left, @right]
    end

    # Null exactly where an operand is null: `arrow-cr`'s arithmetic and
    # comparison kernels propagate nulls, and the checked numeric ops raise on
    # overflow and division by zero rather than nulling. Kleene `and`/`or` add no
    # nulls of their own either, so a known-false conjunct wins without reading
    # `x`.
    def nullable?(schema : Arrow::Schema) : Bool
      @left.nullable?(schema) || @right.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      return eval_boolean(ctx) if @op.boolean?

      if folded = fold_out_of_range(ctx)
        return folded
      end

      # Decimal arithmetic keeps each side's precision and scale: the kernel
      # derives the result dtype from both, so casting to one common dtype first
      # would declare the wrong answer.
      if operands = Coerce.arithmetic_operands(@left, @right, ctx.schema, ctx.types)
        return eval_decimal(ctx, operands)
      end

      target = ctx.coercion_target(@left, @right)
      check_literals_fit(target)

      left = Coerce.cast(ctx.evaluate(@left), target)
      right = Coerce.cast(ctx.evaluate(@right), target)

      Kernels.apply_op(@op, left, right)
    end

    private def eval_decimal(
      ctx : EvalContext,
      operands : Tuple(Arrow::DataType, Arrow::DataType),
    ) : Arrow::ArrayBase
      check_literal_fits(@left, operands[0])
      check_literal_fits(@right, operands[1])

      left = Coerce.cast(ctx.evaluate(@left), operands[0])
      right = Coerce.cast(ctx.evaluate(@right), operands[1])

      Kernels.apply_op(@op, left, right)
    end

    # A comparison against a literal that cannot fit the column's dtype compares
    # the same way for every row, so it folds to a constant:
    # `is_null ? null : constant`, which is what Polars rewrites it to.
    #
    # Without this the safe cast turns the literal into null and the whole
    # comparison silently becomes null.
    #
    # The range comes from the operand's **dtype**, never from evaluating it: this
    # used to materialize the operand to read `data_type` and then evaluate it
    # again for the kernel, so a computed operand cost two evaluations per chunk
    # and a stateful one (`shift`, a strategy fill) advanced its carry twice,
    # answering for the wrong rows.
    private def fold_out_of_range(ctx : EvalContext) : Arrow::BooleanArray?
      return nil unless @op.comparison?

      literal, operand, op = literal_operand
      return nil unless (literal_side = literal) && (column_expr = operand)

      range = integer_range(column_expr.dtype(ctx.schema))
      return nil unless range

      number = integer_literal(literal_side)
      return nil unless number

      minimum, maximum = range
      return nil if number >= minimum && number <= maximum

      above = number > maximum
      constant = case op
                 when .lt?, .lt_eq? then above
                 when .gt?, .gt_eq? then !above
                 when .eq?          then false
                 else                    true
                 end

      Arrow.nullif(
        Datums.constant_boolean(constant, ctx),
        Arrow.is_null(Datums.array(ctx.evaluate(column_expr), ctx)),
      ).as(Arrow::BooleanArray)
    end

    # The literal side (if any), the expression on the other side, and the
    # operator oriented as `column <op> literal`.
    private def literal_operand : Tuple(Lit?, Expr?, BinaryOp)
      if @left.is_a?(Lit) && !@right.is_a?(Lit)
        {@left.as(Lit), @right, mirror(@op)}
      elsif @right.is_a?(Lit) && !@left.is_a?(Lit)
        {@right.as(Lit), @left, @op}
      else
        {nil, nil, @op}
      end
    end

    private def mirror(op : BinaryOp) : BinaryOp
      case op
      in .lt?    then BinaryOp::Gt
      in .lt_eq? then BinaryOp::GtEq
      in .gt?    then BinaryOp::Lt
      in .gt_eq? then BinaryOp::LtEq
      in .eq?    then BinaryOp::Eq
      in .neq?   then BinaryOp::Neq
      in .add?, .sub?, .mul?, .div?, .rem?, .and?, .or?
        op
      end
    end

    private def integer_literal(literal : Lit) : Int128?
      case value = literal.value
      when Int64  then value.to_i128
      when UInt64 then value.to_i128
      end
    end

    private def integer_range(data_type : Arrow::DataType) : Tuple(Int128, Int128)?
      case data_type.kind
      when .int8?                        then {-128_i128, 127_i128}
      when .int16?                       then {-32_768_i128, 32_767_i128}
      when .int32?                       then {-2_147_483_648_i128, 2_147_483_647_i128}
      when .int64?                       then {Int64::MIN.to_i128, Int64::MAX.to_i128}
      when Arrow::DataType::Kind::UInt8  then {0_i128, 255_i128}
      when Arrow::DataType::Kind::UInt16 then {0_i128, 65_535_i128}
      when Arrow::DataType::Kind::UInt32 then {0_i128, 4_294_967_295_i128}
      when Arrow::DataType::Kind::UInt64 then {0_i128, UInt64::MAX.to_i128}
      end
    end

    # Arithmetic cannot fold, so a literal that does not fit is an error rather
    # than a silently nulled row.
    private def check_literals_fit(target : Arrow::DataType) : Nil
      check_literal_fits(@left, target)
      check_literal_fits(@right, target)
    end

    private def check_literal_fits(expr : Expr, target : Arrow::DataType) : Nil
      return unless expr.is_a?(Lit)

      number = integer_literal(expr.as(Lit))
      return unless number

      range = integer_range(target)
      return unless range

      minimum, maximum = range
      return if number >= minimum && number <= maximum

      raise DtypeError.new(
        "literal #{number} does not fit #{target}; cast the column or the literal explicitly"
      )
    end

    # Boolean identities first, so `x & false` and `x | true` never evaluate
    # `x` at all. Safe under Kleene logic: a known false wins in AND, a known
    # true wins in OR, exactly as `and_kleene`/`or_kleene` define it.
    private def eval_boolean(ctx : EvalContext) : Arrow::BooleanArray
      and_op = @op.and?
      left_constant = boolean_literal(@left)
      right_constant = boolean_literal(@right)

      if left_constant == !and_op || right_constant == !and_op
        return Datums.constant_boolean(!and_op, ctx)
      end
      return Datums.boolean_array(ctx.evaluate(@left), ctx) if right_constant == and_op
      return Datums.boolean_array(ctx.evaluate(@right), ctx) if left_constant == and_op

      left = Datums.boolean_array(ctx.evaluate(@left), ctx)
      right = Datums.boolean_array(ctx.evaluate(@right), ctx)
      and_op ? Arrow.and_kleene(left, right) : Arrow.or_kleene(left, right)
    end

    private def boolean_literal(expr : Expr) : Bool?
      case expr
      when Lit
        expr.value.as?(Bool)
      else
        nil
      end
    end

    def to_s(io : IO) : Nil
      io << key
    end

    private def require_boolean(expr : Expr, schema : Arrow::Schema) : Nil
      dtype = expr.dtype(schema)
      return if dtype.kind.boolean? || dtype.kind.null?

      raise DtypeError.new(
        "#{@op.key_name} requires boolean operands; got #{dtype} for #{expr.key}"
      )
    end
  end

  # Arithmetic negation.
  class Neg < Expr
    getter operand : Expr

    def initialize(@operand : Expr)
    end

    def key : String
      "neg(#{@operand.key})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      dtype = @operand.dtype(schema)
      unless dtype.numeric? || dtype.kind.duration?
        raise DtypeError.new("neg requires a numeric column; #{@operand.key} is #{dtype}")
      end

      dtype
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @operand.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      Arrow.neg(Datums.array(ctx.evaluate(@operand), ctx))
    end
  end

  # Logical negation. Nulls stay null.
  class Not < Expr
    getter operand : Expr

    def initialize(@operand : Expr)
    end

    def key : String
      "not(#{@operand.key})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      dtype = @operand.dtype(schema)
      unless dtype.kind.boolean? || dtype.kind.null?
        raise DtypeError.new("not requires a boolean expression; #{@operand.key} is #{dtype}")
      end

      Arrow::DataType.boolean
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @operand.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      Arrow.not(Datums.boolean_array(ctx.evaluate(@operand), ctx))
    end
  end

  # Null predicate: true where the value is null.
  class IsNull < Expr
    getter operand : Expr

    def initialize(@operand : Expr)
    end

    def key : String
      "is_null(#{@operand.key})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      @operand.dtype(schema)
      Arrow::DataType.boolean
    end

    # A null predicate answers every row, so it never carries a null itself.
    def nullable?(schema : Arrow::Schema) : Bool
      false
    end

    def eval(ctx : EvalContext) : Datum
      Arrow.is_null(Datums.array(ctx.evaluate(@operand), ctx))
    end
  end

  # Null predicate: true where the value is present.
  class IsNotNull < Expr
    getter operand : Expr

    def initialize(@operand : Expr)
    end

    def key : String
      "is_not_null(#{@operand.key})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      @operand.dtype(schema)
      Arrow::DataType.boolean
    end

    # A null predicate answers every row, so it never carries a null itself.
    def nullable?(schema : Arrow::Schema) : Bool
      false
    end

    def eval(ctx : EvalContext) : Datum
      Arrow.is_not_null(Datums.array(ctx.evaluate(@operand), ctx))
    end
  end

  # Explicit dtype conversion.
  class Cast < Expr
    getter operand : Expr
    getter target : Arrow::DataType
    getter? strict : Bool

    def initialize(@operand : Expr, @target : Arrow::DataType, @strict : Bool = true)
    end

    def key : String
      # Strictness changes what the node can produce, so it has to be part of
      # the identity: CSE must not merge a strict cast with a nulling one.
      suffix = @strict ? "" : ",non_strict"
      "cast(#{@operand.key},#{@target}#{suffix})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      @operand.dtype(schema)
      @target
    end

    # A strict cast does not change which rows are null — `Coerce.cast_exact`
    # raises rather than turn a value that does not fit into a null — so the
    # operand's flag is the result's flag. A non-strict cast cannot make that
    # claim: it is exactly the mode that invents nulls (Polars' `strict=False`),
    # so its column is nullable whatever the operand is.
    def nullable?(schema : Arrow::Schema) : Bool
      return true unless @strict

      @operand.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      if @strict
        Coerce.cast_exact(ctx.evaluate(@operand), @target, cast_subject(@operand))
      else
        Coerce.cast(ctx.evaluate(@operand), @target)
      end
    end

    private def cast_subject(operand : Expr) : String
      operand.is_a?(Col) ? "column #{operand.name.inspect}" : operand.key
    end
  end

  # Renames an expression's output column.
  class Alias < Expr
    getter operand : Expr
    getter name : String

    def initialize(@operand : Expr, @name : String)
    end

    def key : String
      "alias(#{@operand.key},#{@name})"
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

    def eval(ctx : EvalContext) : Datum
      ctx.evaluate(@operand)
    end
  end

  # Replaces nulls in `operand` with `replacement`.
  class FillNull < Expr
    getter operand : Expr
    getter replacement : Expr

    def initialize(@operand : Expr, @replacement : Expr)
    end

    def key : String
      "fill_null(#{@operand.key},#{@replacement.key})"
    end

    def children : Array(Expr)
      [@operand, @replacement]
    end

    def columns : Array(String)
      (@operand.columns + @replacement.columns).uniq
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      target = @operand.dtype(schema)
      replacement = @replacement.dtype(schema)
      unless Coerce.fillable?(target, replacement)
        raise DtypeError.new(
          "cannot fill #{describe(@operand)} (#{target}) with #{replacement}; " \
          "cast the replacement explicitly"
        )
      end

      target
    end

    # Filling removes nulls; the result is only nullable if the replacement can
    # itself be null.
    def nullable?(schema : Arrow::Schema) : Bool
      @replacement.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      array = Datums.array(ctx.evaluate(@operand), ctx)
      replacement = Coerce.cast(ctx.evaluate(@replacement), array.data_type)

      Datums.zip(Arrow.is_not_null(array), array, replacement)
    end

    private def describe(operand : Expr) : String
      operand.is_a?(Col) ? "column #{operand.name.inspect}" : operand.key
    end
  end

  # Replaces nulls with the previous (`:forward`) or next (`:backward`) valid
  # value in the column — `fill_null(strategy=...)` in Polars.
  #
  # The kernels are `fill_null_forward` / `fill_null_backward`, whose contract is
  # the whole column's: leading nulls stay null for `:forward`, trailing nulls
  # stay null for `:backward`, and a null run crosses chunk boundaries. That last
  # part is why this is the one node that reads beyond the chunk in hand (see
  # `Prism::EvalState`):
  #
  # - `:forward` is streaming. The carry is the previous chunk's *output*, so a
  #   chunk costs one kernel call over two chunks and holds one chunk of memory.
  # - `:backward` cannot know whether the next valid value is in the next chunk,
  #   so the operand is evaluated once for the whole frame, filled by one
  #   `Arrow.fill_null_backward(ChunkedArray)` call, and each chunk is handed its
  #   slice. The cache is per execution and per `key`.
  #
  # Outside a frame-wide verb there is no chunk position (a group slice, a sorted
  # batch), and the fill then applies within that batch alone — correct for an
  # aggregate over one group, which is what such a batch is.
  class FillNullStrategy < Expr
    getter operand : Expr
    getter strategy : Symbol

    def initialize(@operand : Expr, strategy : Symbol)
      @strategy = FillNullStrategy.require_strategy(strategy)
    end

    # Rejects anything but `:forward` and `:backward` where the user wrote it,
    # rather than on the first row that would need filling.
    def self.require_strategy(strategy : Symbol) : Symbol
      return strategy if strategy == :forward || strategy == :backward

      raise ArgumentError.new(
        "unknown fill_null strategy #{strategy.inspect}; use :forward or :backward"
      )
    end

    # The dtypes `arrow-cr` registers a `fill_null_*` kernel for: numerics
    # (decimals included), temporals (intervals included), `Null`, boolean and the
    # string/binary families with their large and view forms. Nested types,
    # dictionaries, unions and run-end encodings raise there, so they are skipped
    # here instead. `arrow-cr` keeps that list in a private
    # `fill_null_supported?`, so this is the same rule written twice — the dtype
    # matrix in `spec/prism/fill_null_strategy_spec.cr` is what keeps the two
    # honest.
    def self.supported?(dtype : Arrow::DataType) : Bool
      return true if dtype.numeric? || dtype.temporal?

      case dtype.kind
      when .null?, .boolean?, .fixed_size_binary?,
           .binary?, .large_binary?, .binary_view?,
           .utf8?, .large_utf8?, .utf8_view?
        true
      else
        false
      end
    end

    def key : String
      "fill_null_#{@strategy}(#{@operand.key})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      dtype = @operand.dtype(schema)
      unless FillNullStrategy.supported?(dtype)
        raise DtypeError.new(
          "#{describe(@operand)} cannot be filled #{@strategy} (#{dtype}); " \
          "fill_null supports numeric, temporal, boolean, string and binary columns"
        )
      end

      dtype
    end

    # A fill removes nulls but cannot prove it removed the last one: a column
    # that is null all the way to the end (`:forward`) or from the start
    # (`:backward`) keeps its nulls. So the flag is the operand's.
    def nullable?(schema : Arrow::Schema) : Bool
      @operand.nullable?(schema)
    end

    # A fill borrows another row's value, so it cannot be pushed into a reader.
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
      return fill_within(array) if state.nil? || index.nil?

      if @strategy == :forward
        state.carry(key, fill_forward(state.carry(key), array))
      else
        fill_backward(state, index, array)
      end
    end

    # `previous` is the previous chunk's output, so its last slot already holds
    # the last valid observation; handing both chunks to the kernel is exactly
    # what its own chunked path does, and taking the second one back keeps the
    # work bounded by one chunk.
    private def fill_forward(
      previous : Arrow::ArrayBase?,
      chunk : Arrow::ArrayBase,
    ) : Arrow::ArrayBase
      return Arrow.fill_null_forward(chunk) unless previous

      combined = Arrow::ChunkedArray.new([previous, chunk], chunk.data_type)
      Arrow.fill_null_forward(combined).chunks[1]
    end

    # Runs on the first evaluation for this key; `eval` answers the later chunks
    # from the cache.
    private def fill_backward(
      state : EvalState,
      index : Int32,
      chunk : Arrow::ArrayBase,
    ) : Arrow::ArrayBase
      column = state.chunks_of(@operand, index, chunk)
      state.store(key, Arrow.fill_null_backward(column).chunks)[index]
    end

    private def fill_within(chunk : Arrow::ArrayBase) : Arrow::ArrayBase
      @strategy == :forward ? Arrow.fill_null_forward(chunk) : Arrow.fill_null_backward(chunk)
    end

    private def describe(operand : Expr) : String
      operand.is_a?(Col) ? "column #{operand.name.inspect}" : operand.key
    end

    def to_s(io : IO) : Nil
      io << key
    end
  end

  # First non-null value across the operands, in order.
  class Coalesce < Expr
    getter operands : Array(Expr)

    def initialize(@operands : Array(Expr))
    end

    def key : String
      "coalesce(#{@operands.map(&.key).join(",")})"
    end

    def children : Array(Expr)
      @operands
    end

    def columns : Array(String)
      @operands.flat_map(&.columns).uniq!
    end

    def to_s(io : IO) : Nil
      io << key
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      target = @operands.first.dtype(schema)
      @operands[1..].each { |operand| target = Coerce.unify(target, operand.dtype(schema)) }
      target
    end

    # A coalesce is nullable only if every operand is: a non-null operand on
    # either side supplies the row.
    def nullable?(schema : Arrow::Schema) : Bool
      @operands.all?(&.nullable?(schema))
    end

    def eval(ctx : EvalContext) : Datum
      accumulator = Datums.array(ctx.evaluate(@operands.first), ctx)

      @operands[1..].each do |operand|
        replacement = Coerce.cast(ctx.evaluate(operand), accumulator.data_type)
        accumulator = Datums.zip(
          Arrow.is_not_null(accumulator),
          accumulator,
          replacement,
        )
      end

      accumulator
    end
  end

  # Row-aligned conditional: `then_value` where `condition` is true, `else_value`
  # otherwise.
  #
  # A null condition selects `else_value`. That is what `Arrow.zip` does — a null
  # mask reads as false — and what Polars' `when/then/otherwise` does, so the
  # result never carries a null the selected branch does not have. It is also what
  # makes nesting (`Prism.case_when`) mean "first branch that matches", since a
  # null condition matches nothing.
  #
  # The branches are coerced with `Prism::Coerce.target`, so a literal follows the
  # same rule arithmetic uses: `if_else(cond, int32_col, 7)` stays `Int32`, while
  # `if_else(cond, int_col, 1.5)` widens to `Float64` instead of truncating. The
  # condition has to be boolean, checked by `#dtype` before any data is read.
  class IfElse < Expr
    getter condition : Expr
    getter then_value : Expr
    getter else_value : Expr

    def initialize(@condition : Expr, @then_value : Expr, @else_value : Expr)
    end

    def key : String
      "if_else(#{@condition.key},#{@then_value.key},#{@else_value.key})"
    end

    def children : Array(Expr)
      [@condition, @then_value, @else_value]
    end

    def columns : Array(String)
      (@condition.columns + @then_value.columns + @else_value.columns).uniq
    end

    def to_s(io : IO) : Nil
      io << key
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      require_boolean!(@condition.dtype(schema))
      # `Coerce.target` rather than a bare unify, so a literal branch follows the
      # same rule arithmetic does: it adopts the column's dtype when the cast is
      # lossless (`int32_col` + `lit(7)` stays `Int32`) and widens both sides when
      # it is not (`int_col` against `1.5` runs in `Float64`).
      Coerce.target(@then_value, @else_value, schema)
    end

    # A null condition selects the else branch, so a non-null `else_value`
    # already rules out nulls; a null `then_value` is reachable whenever the
    # condition is true.
    def nullable?(schema : Arrow::Schema) : Bool
      @then_value.nullable?(schema) || @else_value.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      target = dtype(ctx.schema)
      mask = Datums.array(ctx.evaluate(@condition), ctx)

      Datums.zip(
        mask.as(Arrow::BooleanArray),
        Coerce.cast(ctx.evaluate(@then_value), target),
        Coerce.cast(ctx.evaluate(@else_value), target),
      )
    end

    private def require_boolean!(dtype : Arrow::DataType) : Nil
      return if dtype.kind.boolean?

      raise DtypeError.new(
        "if_else needs a boolean condition, got #{dtype}"
      )
    end
  end

  # Set membership: whether each row's value is in a constant set.
  #
  # The set is encoded once, when the expression is built, so a 12k-title set is
  # not rebuilt per chunk and does not have to be written as a 12k-term `|` chain
  # of equalities. `Prism::RowKeys`' rule applies: the set array is the constant,
  # only the operand reads data.
  #
  # Nulls follow comparisons: a null cell yields null, so `filter` and `remove`
  # behave exactly as they do for `col("x") == "y"`. `nulls_equal: true` treats
  # null as a value instead — null then matches only when the set itself contains
  # null, which is what Arrow's kernel does and what a boolean mask usually wants.
  class IsIn < Expr
    getter operand : Expr
    getter values : Arrow::ArrayBase
    getter? nulls_equal : Bool
    getter digest : String

    def initialize(
      @operand : Expr,
      @values : Arrow::ArrayBase,
      @nulls_equal : Bool = false,
    )
      # The set is a constant, so its key is a digest rather than its contents:
      # plans, `explain` and CSE keys stay short and printable, and two different
      # sets of the same size still get different keys. `Prism::Values` is the
      # one materialization point, so this works for any dtype the set can hold.
      @digest = Prism::Values.extract(@values).hash.to_s(16)
    end

    def key : String
      suffix = @nulls_equal ? ",nulls_equal" : ""
      "is_in(#{@operand.key},#{@values.len},#{@digest}#{suffix})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def to_s(io : IO) : Nil
      io << key
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      # Raising here is what rejects `col("i").is_in(["a"])` before any data is
      # read; `Membership.matches` computes the same target at run time.
      Membership.target(@operand.dtype(schema), @values.data_type)
      Arrow::DataType.boolean
    end

    # Membership propagates the operand's nulls: a null cell is not in any set.
    # With `nulls_equal: true` null is a value, so the answer is never null.
    def nullable?(schema : Arrow::Schema) : Bool
      @nulls_equal ? false : @operand.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      Membership.matches(
        Datums.array(ctx.evaluate(@operand), ctx),
        @values,
        @nulls_equal,
      )
    end
  end
end
