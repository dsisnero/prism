module Prism
  # The direction a strategy fill carries the nearest valid value.
  #
  # The kernels are Arrow's own (`Arrow.fill_null_forward` /
  # `Arrow.fill_null_backward`, C++ chunk 6), so the edge rules are the pin's: a
  # leading null stays null going `Forward`, a trailing null stays null going
  # `Backward`, and the carry crosses chunk boundaries — a null at the start of
  # the second batch borrows from the last valid row of the first.
  #
  # **This is a column verb, not an expression.** Unlike the value forms of
  # `fill_null`, the result at row *n* depends on every earlier row of the
  # whole column, not on the chunk that row happens to live in. Expression
  # nodes evaluate one chunk at a time and expressions are pure values
  # (principle 5), so an `Expr` cannot carry the last valid value between
  # chunks without becoming stateful. The surfaces that see a column as a
  # column take the keyword instead: `Series#fill_null`,
  # `DataFrame#fill_null` and `LazyFrame#fill_null` (via `Plan::FillNull`).
  # `Expr#fill_null` keeps only the value form. See
  # [docs/polars-parity.md](../../docs/polars-parity.md).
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
