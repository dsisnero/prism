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
        target = begin
          Coerce.target(@left, @right, schema)
        rescue error : DtypeError
          raise DtypeError.new(
            "#{@left.error_subject} #{@op.key_name} #{@right.error_subject}: #{error.message}"
          )
        end
        # A nested value has no comparison kernel (arrow-rs' `eq` refuses it), so
        # the dtype check names the operand instead of letting the kernel raise.
        if target.nested?
          raise DtypeError.new(
            "cannot compare #{@left.error_subject} (#{target}) values; " \
            "compare a field of the value instead"
          )
        end
        Arrow::DataType.boolean
      else
        begin
          Coerce.arithmetic_plan(@op, @left, @right, schema).result
        rescue error : DtypeError
          # `Coerce` speaks in dtypes; the caller wrote columns. Naming both
          # operands keeps the same rule the `Series` verbs follow (`"v":
          # cannot combine ...`) on the expression surface too.
          raise DtypeError.new(
            "#{@left.error_subject} #{@op.key_name} #{@right.error_subject}: #{error.message}"
          )
        end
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

      # A comparison accepts every dtype the comparison kernels do, so it unifies
      # both sides to one target; arithmetic casts each side to its own operand
      # dtype.
      if @op.comparison?
        target = ctx.comparison_target(@left, @right)
        check_literals_fit(target)
        # Two `Null` operands have nothing to compare and Arrow's kernels refuse
        # the pair; null propagation answers every row null instead.
        return Datums.null_boolean(ctx) if target.kind.null?

        left = Coerce.cast(ctx.evaluate(@left), target)
        right = Coerce.cast(ctx.evaluate(@right), target)

        return Kernels.apply_op(@op, left, right)
      end

      # The same plan `#dtype` declares: each side is cast to its own operand
      # dtype (a decimal keeps its precision and scale, a timestamp keeps its
      # unit) and the kernel derives the result, so the declared dtype and the
      # produced array cannot disagree.
      eval_plan(ctx, ctx.arithmetic_plan(@op, @left, @right))
    end

    private def eval_plan(ctx : EvalContext, plan : Coerce::ArithmeticPlan) : Arrow::ArrayBase
      check_literal_fits(@left, plan.left)
      check_literal_fits(@right, plan.right)

      left = Coerce.cast(ctx.evaluate(@left), plan.left)
      right = Coerce.cast(ctx.evaluate(@right), plan.right)

      Kernels.apply_op(@op, left, right)
    end

    # A comparison against a literal that cannot fit the column's dtype compares
    # the same way for every row, so it folds to a constant:
    # `is_null ? null : constant`, which is what Polars rewrites it to.
    #
    # Without this the safe cast turns the literal into null and the whole
    # comparison silently becomes null.
    private def fold_out_of_range(ctx : EvalContext) : Arrow::BooleanArray?
      return nil unless @op.comparison?

      literal, operand, op = literal_operand
      return nil unless (literal_side = literal) && (column_expr = operand)

      column = Datums.array(ctx.evaluate(column_expr), ctx)
      range = integer_range(column.data_type)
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
        Arrow.is_null(column),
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
      Coerce.integer_range(data_type)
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
      return dtype if negatable?(dtype)

      raise DtypeError.new(
        "neg requires a signed numeric or duration column; " \
        "#{@operand.error_subject} is #{dtype}"
      )
    end

    # Arrow's negation kernel implements the signed widths, the decimals, the
    # floats and durations; an unsigned value has no two's-complement negative,
    # so the kernel refuses it and the declaration has to refuse it too.
    private def negatable?(dtype : Arrow::DataType) : Bool
      return true if dtype.kind.duration?

      dtype.numeric? && !dtype.unsigned_integer?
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
    getter? overflowing : Bool

    def initialize(
      @operand : Expr,
      @target : Arrow::DataType,
      @strict : Bool = true,
      @overflowing : Bool = false,
    )
    end

    def key : String
      # Strictness and the wrapping rule change what the node can produce, so
      # both have to be part of the identity: CSE must not merge a strict cast
      # with a nulling one, or either with a wrapping one.
      suffix = @strict ? "" : ",non_strict"
      suffix += ",overflowing" if @overflowing
      "cast(#{@operand.key},#{@target}#{suffix})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      source = @operand.dtype(schema)
      ensure_pair(source)
      @target
    end

    # Refuses a pair the cast kernel does not implement, before any data is read.
    #
    # `Arrow.can_cast_types` is not the gate: it says no to `Utf8` -> `Date32`
    # (which works) and yes to `Interval` -> `Int64` (which raises). A zero-row
    # array asks the kernel the pair question directly and costs no data, so
    # `dtype` reports the target exactly when `eval` can produce it. A value the
    # target cannot represent is still a cast-time failure (`cast_exact`), not a
    # dtype one — the probe carries no values.
    private def ensure_pair(source : Arrow::DataType) : Nil
      return if source == @target
      return if @overflowing && Coerce.overflowable?(source, @target)
      return if pair_castable?(source)

      raise DtypeError.new(
        "cannot cast #{@operand.error_subject} from #{source} to #{@target}: " \
        "the cast kernel does not support that pair"
      )
    end

    private def pair_castable?(source : Arrow::DataType) : Bool
      Arrow.cast(Arrow.new_null_array(source, 0), @target)
      true
    rescue Arrow::ArrowError
      false
    rescue
      # A layout with no empty representation (a run-end or union type) cannot
      # answer the probe; leave it to the kernel rather than refusing a cast that
      # may work.
      true
    end

    # A strict cast does not change which rows are null — `Coerce.cast_exact`
    # raises rather than turn a value that does not fit into a null — so the
    # operand's flag is the result's flag. A non-strict cast cannot make that
    # claim: it is exactly the mode that invents nulls (Polars' `strict=False`),
    # so its column is nullable whatever the operand is — unless the pair is
    # numeric and `overflowing` applies, because wrapping has no failure mode and
    # therefore nulls nothing.
    def nullable?(schema : Arrow::Schema) : Bool
      if @overflowing && Coerce.overflowable?(@operand.dtype(schema), @target)
        return @operand.nullable?(schema)
      end
      return true unless @strict

      @operand.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      datum = ctx.evaluate(@operand)
      if @overflowing && Coerce.overflowable?(ctx.types.dtype(@operand), @target)
        Coerce.cast_overflowing(datum, @target)
      elsif @strict
        Coerce.cast_exact(datum, @target, @operand.error_subject)
      else
        Coerce.cast(datum, @target)
      end
    rescue error : Arrow::ArrowError
      # An unsupported pair (`Binary` to `Int64`, `Interval` to anything) is
      # rejected by the kernel, whose message names the dtypes but not the
      # column. `DtypeError` is the one this layer raises, so it says both.
      raise DtypeError.new(
        "cannot cast #{@operand.error_subject} from " \
        "#{@operand.dtype(ctx.schema)} to #{@target}: #{error.message}"
      )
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

    # Filling removes an operand's nulls, so a replacement that cannot be null
    # makes the column non-null. A nullable replacement only matters where the
    # operand had a hole, which is why a non-null operand stays non-null even
    # when filled with null — and why filling nulls with null, a no-op, cannot
    # widen a solid column.
    def nullable?(schema : Arrow::Schema) : Bool
      return false unless @operand.nullable?(schema)

      @replacement.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      # `dtype` is the one place the fill rule lives: asking it here makes the
      # evaluation refuse exactly what the declaration refuses, instead of a
      # safe cast quietly turning `fill_null(0)` on a string column into "0".
      target = dtype(ctx.schema)
      array = Datums.array(ctx.evaluate(@operand), ctx)
      replacement = Coerce.cast(ctx.evaluate(@replacement), target)

      Datums.zip(Arrow.is_not_null(array), array, replacement)
    end

    private def describe(operand : Expr) : String
      operand.is_a?(Col) ? "column #{operand.name.inspect}" : operand.key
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
    rescue error : DtypeError
      raise DtypeError.new("#{key}: #{error.message}")
    end

    # A coalesce is nullable only if every operand is: a non-null operand on
    # either side supplies the row.
    def nullable?(schema : Arrow::Schema) : Bool
      @operands.all?(&.nullable?(schema))
    end

    def eval(ctx : EvalContext) : Datum
      # Cast to the dtype `#dtype` declares: the operands can disagree (an
      # `Int32` and an `Int64` column, `Utf8` and `LargeUtf8`), and keeping the
      # first operand's dtype made the produced array disagree with the schema
      # the planner built — `RecordBatch.try_new` then refused the result.
      target = dtype(ctx.schema)
      accumulator = Datums.array(Coerce.cast(ctx.evaluate(@operands.first), target), ctx)
      # Every operand is null, so the coalesce is too; `zip` has no Null arm.
      return accumulator if target.kind.null?

      @operands[1..].each do |operand|
        replacement = Coerce.cast(ctx.evaluate(operand), target)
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
      require_boolean!(@condition, schema)
      # `Coerce.target` rather than a bare unify, so a literal branch follows the
      # same rule arithmetic does: it adopts the column's dtype when the cast is
      # lossless (`int32_col` + `lit(7)` stays `Int32`) and widens both sides when
      # it is not (`int_col` against `1.5` runs in `Float64`).
      begin
        Coerce.target(@then_value, @else_value, schema)
      rescue error : DtypeError
        raise DtypeError.new(
          "if_else branches #{@then_value.error_subject} and " \
          "#{@else_value.error_subject}: #{error.message}"
        )
      end
    end

    # A null condition selects the else branch, so a non-null `else_value`
    # already rules out nulls; a null `then_value` is reachable whenever the
    # condition is true.
    def nullable?(schema : Arrow::Schema) : Bool
      @then_value.nullable?(schema) || @else_value.nullable?(schema)
    end

    def eval(ctx : EvalContext) : Datum
      target = dtype(ctx.schema)
      mask = Datums.boolean_array(ctx.evaluate(@condition), ctx)

      Datums.zip(
        mask,
        Coerce.cast(ctx.evaluate(@then_value), target),
        Coerce.cast(ctx.evaluate(@else_value), target),
      )
    end

    private def require_boolean!(condition : Expr, schema : Arrow::Schema) : Nil
      dtype = condition.dtype(schema)
      # A `Null` condition has no true row, so every row selects the else
      # branch — the same rule a null mask already follows in `Arrow.zip`.
      return if dtype.kind.boolean? || dtype.kind.null?

      raise DtypeError.new(
        "if_else needs a boolean condition; #{condition.error_subject} is #{dtype}"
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
      begin
        Membership.target(@operand.dtype(schema), @values.data_type)
      rescue error : DtypeError
        raise DtypeError.new("#{@operand.error_subject}: #{error.message}")
      end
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
