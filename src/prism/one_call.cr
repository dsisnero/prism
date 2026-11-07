module Prism
  # The one-call aggregate rule, shared by `GroupBy` and `LazyGroupBy`.
  #
  # "Sum every eligible column" is three rules in one: the output keeps the input
  # column's name (Polars' naming), the default set is the columns the aggregate
  # can reduce, and a grouping key is never an aggregate column. Both surfaces ask
  # this module, so they cannot drift on the naming, the eligibility filter or the
  # errors.
  module OneCall
    extend self

    # The aggregate expressions for `fn`, keyed by output name.
    #
    # `requested` names the columns; an empty list means every eligible column
    # that is not a grouping key. Raises `ColumnNotFound` for a name the frame
    # does not have, `DuplicateColumn` for a grouping key, and `DtypeError` when
    # the default form finds nothing to aggregate.
    def aggregates(
      fn : AggFn,
      requested : Enumerable(String | Symbol),
      keys : Array(String),
      fields : Arrow::Fields,
    ) : Hash(String, Expr)
      available = fields.map(&.name)
      names = requested.map(&.to_s)
      names = default_columns(fn, keys, fields) if names.empty?

      if names.empty?
        raise DtypeError.new(
          "#{fn.key_name}: no column supports it " \
          "(columns: #{available.join(", ")}); name the columns explicitly"
        )
      end

      aggregates = {} of String => Expr
      names.each do |name|
        raise ColumnNotFound.new(name, available) unless available.includes?(name)
        if keys.includes?(name)
          raise DuplicateColumn.new(
            name,
            "#{name.inspect} is a grouping key; aggregating it would duplicate the column",
          )
        end

        aggregates[name] = expression(fn, name)
      end
      aggregates
    end

    # The `count` with no column names: one `count` column holding the rows per
    # group, counted from a column the plan already reads.
    #
    # `key_columns` are the grouping keys that are (aliases of) plain columns;
    # `columns` is every column, used when no key is one. Counting from a key
    # rather than an arbitrary first column keeps the scan projection narrow.
    def row_count(
      key_names : Array(String),
      key_columns : Array(String),
      columns : Array(String),
    ) : Hash(String, Expr)
      if key_names.includes?("count")
        raise DuplicateColumn.new(
          "count",
          "\"count\" is a grouping key; the row count would duplicate the column",
        )
      end

      source = key_columns.first? || columns.first?
      unless source
        raise UnsupportedOperation.new("count needs at least one column to count rows")
      end

      {"count" => Prism.col(source).count_all.as(Expr)}
    end

    # The plain column a grouping key reads, digging through an alias, or `nil`
    # for a computed key.
    def key_column(key : Expr) : String?
      case key
      when Col   then key.name
      when Alias then key_column(key.operand)
      else            nil
      end
    end

    # Turns an `AggFn` into the expression the named form would hand-write.
    def expression(fn : AggFn, column : String) : Expr
      expr = Prism.col(column)
      case fn
      in .sum?       then expr.sum
      in .mean?      then expr.mean
      in .min?       then expr.min
      in .max?       then expr.max
      in .count?     then expr.count
      in .count_all? then expr.count_all
      in .n_unique?  then expr.n_unique
      in .first?     then expr.first
      in .last?      then expr.last
      in .std?       then expr.std
      in .variance?  then expr.variance
      in .median?    then expr.median
      end
    end

    # Every column the aggregate can run on when no names are given. Keys are
    # excluded because they are already emitted.
    private def default_columns(
      fn : AggFn,
      keys : Array(String),
      fields : Arrow::Fields,
    ) : Array(String)
      fields.to_a.each_with_object([] of String) do |field, memo|
        next if keys.includes?(field.name)
        next unless default_candidate?(fn, field.data_type)

        memo << field.name
      end
    end

    # Which dtypes each aggregate can reduce. `Series#sum`/`#mean` accept integers
    # and floats only, so a boolean `sum` is excluded here rather than raising
    # mid-execution; `min`/`max` also take booleans and strings.
    private def default_candidate?(fn : AggFn, dtype : Arrow::DataType) : Bool
      numeric = dtype.integer? || dtype.floating?
      case fn
      in .sum?, .mean?, .median?, .std?, .variance?
        numeric
      in .min?, .max?
        numeric || dtype.kind.boolean? || dtype.string?
      in .count?, .count_all?, .n_unique?, .first?, .last?
        true
      end
    end
  end
end
