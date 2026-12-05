module Prism
  # The direction a strategy fill carries the nearest valid value.
  #
  # The kernels are Arrow's own (`Arrow.fill_null_forward` /
  # `Arrow.fill_null_backward`, C++ chunk 6), so the edge rules are the pin's: a
  # leading null stays null going `Forward`, a trailing null stays null going
  # `Backward`, and the carry crosses chunk boundaries — a null at the start of
  # the second batch borrows from the last valid row of the first.
  #
  # **The column verbs and the expression share one kernel rule.** The result at
  # row *n* depends on every earlier row of the whole column, so the surface
  # that sees a column as a column takes the keyword directly:
  # `Series#fill_null`, `DataFrame#fill_null` and `LazyFrame#fill_null` (via
  # `Plan::FillNull`). The expression form, `Expr#fill_null(strategy:)`, is a
  # column-level node (`StrategyFill`): the verbs consolidate a chunked frame
  # before evaluating it, exactly as they do for `shift`/`rank`, so the carry
  # still crosses chunk boundaries. The value form stays element-wise.
  enum FillStrategy
    Forward
    Backward

    # Accepts either spelling, so `:forward` (the Polars keyword) and
    # `FillStrategy::Forward` are interchangeable.
    def self.from(strategy : FillStrategy | Symbol) : FillStrategy
      return strategy if strategy.is_a?(FillStrategy)

      case strategy
      when :forward  then Forward
      when :backward then Backward
      else
        raise ArgumentError.new(
          "unknown fill strategy #{strategy.inspect} " \
          "(expected :forward or :backward)"
        )
      end
    end

    # The spelling used in plan descriptions and error messages.
    def label : String
      forward? ? "forward" : "backward"
    end

    def to_s(io : IO) : Nil
      io << label
    end
  end
end
