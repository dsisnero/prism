module Prism
  # The aggregation a grouped expression applies within each group.
  enum AggFn
    Sum
    Mean
    Min
    Max
    Count
    CountAll
    NUnique
    First
    Last
    Std
    Variance
    Median

    def key_name : String
      case self
      in .sum?       then "sum"
      in .mean?      then "mean"
      in .min?       then "min"
      in .max?       then "max"
      in .count?     then "count"
      in .count_all? then "count_all"
      in .n_unique?  then "n_unique"
      in .first?     then "first"
      in .last?      then "last"
      in .std?       then "std"
      in .variance?  then "variance"
      in .median?    then "median"
      end
    end

    # Aggregates that count rows or distinct values.
    def count_like? : Bool
      count? || count_all? || n_unique?
    end

    # Aggregates whose output is Float64 regardless of the input dtype.
    def float_output? : Bool
      mean? || std? || variance? || median?
    end
  end

  # An aggregation applied to an expression inside `GroupBy#aggregate`.
  #
  # `eval` receives one group's rows (a batch slice) and returns a length-1
  # array, which the group executor concatenates across groups.
  class Agg < Expr
    getter fn : AggFn
    getter operand : Expr

    def initialize(@fn : AggFn, @operand : Expr)
    end

    def key : String
      "#{@fn.key_name}(#{@operand.key})"
    end

    def children : Array(Expr)
      [@operand]
    end

    def columns : Array(String)
      @operand.columns
    end

    def dtype(schema : Arrow::Schema) : Arrow::DataType
      input = @operand.dtype(schema)
      return Arrow::DataType.uint32 if @fn.count_like?
      return Arrow::DataType.float64 if @fn.float_output?

      input
    end

    # Whether a group's value can be null.
    #
    # A group always has at least one row, so counting never nulls and a non-null
    # operand keeps `sum`/`min`/`max`/`first`/`last`/`mean`/`median` non-null (a
    # one-value group has a value, a mean and a median). The sample statistics are
    # the exception: one value is not a sample of two, so `std`/`variance` answer
    # nil. A nullable operand can be all-null within a group, which nulls every
    # value aggregate.
    def nullable?(schema : Arrow::Schema) : Bool
      case @fn
      in .count?, .count_all?, .n_unique?
        false
      in .std?, .variance?
        true
      in .sum?, .mean?, .min?, .max?, .median?, .first?, .last?
        @operand.nullable?(schema)
      end
    end

    def eval(ctx : EvalContext) : Datum
      array = Datums.array(ctx.evaluate(@operand), ctx)
      # Name the column, not "aggregate": a wrong dtype for the function is
      # reported by `Series#sum`/`#std`/… and has to say which column it was.
      series = Series.new(@operand.error_name, [array] of Arrow::ArrayBase, array.data_type)

      case @fn
      when .first?
        # A slice is a view, so no value is materialized for first/last.
        array.slice(0, Math.min(1, array.len))
      when .last?
        array.len == 0 ? array.slice(0, 0) : array.slice(array.len - 1, 1)
      else
        Aggregates.array(value_for(@fn, series, array), output_dtype(array.data_type))
      end
    end

    private def value_for(fn : AggFn, series : Series, array : Arrow::ArrayBase) : Value
      case fn
      in .sum?       then series.sum
      in .mean?      then series.mean
      in .min?       then series.min
      in .max?       then series.max
      in .count?     then series.count
      in .count_all? then series.size
      in .n_unique?
        Aggregates.count_distinct(array)
      in .std?      then series.std
      in .variance? then series.variance
      in .median?   then series.median
      in .first?, .last?
        raise UnsupportedOperation.new("#{fn.key_name} returns a slice, not a scalar")
      end
    end

    private def output_dtype(input : Arrow::DataType) : Arrow::DataType
      return Arrow::DataType.uint32 if @fn.count_like?
      return Arrow::DataType.float64 if @fn.float_output?

      input
    end
  end

  # Aggregation verbs on expressions.
  abstract class Expr
    # Sum of non-null values within each group.
    def sum : Expr
      Agg.new(AggFn::Sum, self)
    end

    # Arithmetic mean within each group.
    def mean : Expr
      Agg.new(AggFn::Mean, self)
    end

    def min : Expr
      Agg.new(AggFn::Min, self)
    end

    def max : Expr
      Agg.new(AggFn::Max, self)
    end

    # Non-null value count.
    def count : Expr
      Agg.new(AggFn::Count, self)
    end

    # Row count, including nulls.
    def count_all : Expr
      Agg.new(AggFn::CountAll, self)
    end

    # Distinct values within each group, null included as one value.
    def n_unique : Expr
      Agg.new(AggFn::NUnique, self)
    end

    def first : Expr
      Agg.new(AggFn::First, self)
    end

    def last : Expr
      Agg.new(AggFn::Last, self)
    end

    def std : Expr
      Agg.new(AggFn::Std, self)
    end

    def variance : Expr
      Agg.new(AggFn::Variance, self)
    end

    def median : Expr
      Agg.new(AggFn::Median, self)
    end
  end
end
