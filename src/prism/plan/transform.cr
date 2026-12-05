module Prism
  module Plan
    # Row filter. The optimizer pushes it into a scan when it can, otherwise it
    # stays here and runs eagerly.
    class Filter < Node
      getter input : Node
      getter expr : Expr

      def initialize(@input : Node, @expr : Expr)
      end

      def schema : Arrow::Schema
        @input.schema
      end

      def children : Array(Node)
        [@input]
      end

      def rebuild(children : Array(Node)) : Node
        Filter.new(children[0], @expr)
      end

      def execute : DataFrame
        @input.execute.filter(@expr)
      end

      def describe(io : IO, indent : Int) : Nil
        line(io, indent, "Filter #{@expr.key}")
        describe_children(io, indent)
      end
    end

    # Projection. A bare `Col` is a view of the input column.
    class Select < Node
      getter input : Node
      getter exprs : Array(Expr)

      def initialize(@input : Node, @exprs : Array(Expr))
        raise ArgumentError.new("select needs at least one column") if @exprs.empty?
      end

      def schema : Arrow::Schema
        # `select` is a projection, so the table keeps its schema metadata (the
        # same rule as `Arrow::Schema#project`, and what the eager verb does).
        Arrow::Schema.new(@exprs.map do |expr|
          Prism.output_field(expr, Plan.output_name(expr), @input.schema)
        end, @input.schema.metadata)
      end

      def children : Array(Node)
        [@input]
      end

      def rebuild(children : Array(Node)) : Node
        Select.new(children[0], @exprs)
      end

      def execute : DataFrame
        @input.execute.select(@exprs)
      end

      def describe(io : IO, indent : Int) : Nil
        names = @exprs.map { |expr| Plan.output_name(expr) }
        line(io, indent, "Select [#{names.join(", ")}]")
        describe_children(io, indent)
      end
    end

    # Adds or replaces one column.
    class WithColumn < Node
      getter input : Node
      getter name : String
      getter expr : Expr

      def initialize(@input : Node, @name : String, @expr : Expr)
      end

      def schema : Arrow::Schema
        field = Prism.output_field(@expr, @name, @input.schema)
        fields = @input.schema.fields.to_a
        index = fields.index { |existing| existing.name == @name }

        if index
          replaced = fields.dup
          replaced[index] = field
          Arrow::Schema.new(replaced, @input.schema.metadata)
        else
          Arrow::Schema.new(fields + [field], @input.schema.metadata)
        end
      end

      def children : Array(Node)
        [@input]
      end

      def rebuild(children : Array(Node)) : Node
        WithColumn.new(children[0], @name, @expr)
      end

      def execute : DataFrame
        @input.execute.with_column(@name, @expr)
      end

      def describe(io : IO, indent : Int) : Nil
        line(io, indent, "WithColumn #{@name} = #{@expr.key}")
        describe_children(io, indent)
      end
    end

    # Reorders rows; exposes a `slice` so a limit attaches to this node
    # instead of sitting above it.
    class Sort < Node
      getter input : Node
      getter keys : Array(SortKey)
      getter slice : Slice?

      def initialize(@input : Node, @keys : Array(SortKey), @slice : Slice? = nil)
      end

      def schema : Arrow::Schema
        @input.schema
      end

      def children : Array(Node)
        [@input]
      end

      def rebuild(children : Array(Node)) : Node
        Sort.new(children[0], @keys, @slice)
      end

      def with_slice(slice : Slice) : Sort
        Sort.new(@input, @keys, slice)
      end

      def execute : DataFrame
        input = @input.execute
        slice = @slice
        if slice
          input.sort_by_slice(@keys, slice.offset, slice.count)
        else
          input.sort_by(@keys)
        end
      end

      def describe(io : IO, indent : Int) : Nil
        described = @keys.map do |key|
          "#{key.expr.key} #{key.descending? ? "desc" : "asc"}"
        end
        line(io, indent, "Sort [#{described.join(", ")}]")
        if slice = @slice
          line(io, indent + 1, "slice: offset=#{slice.offset} count=#{slice.count}")
        end
        describe_children(io, indent)
      end
    end

    # Carries the nearest valid value into every column's null slots.
    #
    # The value and hash forms of `fill_null` become `WithColumn` over a
    # `FillNull` expression; the strategy form cannot, because the answer at row
    # *n* depends on the rest of the column. A node is the smallest thing that
    # sees whole columns and still lets the optimizer prune below it.
    class FillNull < Node
      getter input : Node
      getter strategy : FillStrategy

      def initialize(@input : Node, @strategy : FillStrategy)
      end

      # Trailing (`:forward`) or leading (`:backward`) nulls survive, so the
      # schema is unchanged — dtypes and nullability included.
      def schema : Arrow::Schema
        @input.schema
      end

      def children : Array(Node)
        [@input]
      end

      def rebuild(children : Array(Node)) : Node
        FillNull.new(children[0], @strategy)
      end

      def execute : DataFrame
        @input.execute.fill_null(strategy: @strategy)
      end

      def describe(io : IO, indent : Int) : Nil
        line(io, indent, "FillNull #{@strategy.label}")
        describe_children(io, indent)
      end
    end

    # Prepends a positional row number.
    #
    # A node rather than an expression: the number of a row depends on the rows
    # before it, which the per-batch expression evaluator cannot see. It is also
    # the reason no rewrite may move work across it — numbering after a filter or
    # a window is not the filter or window of a numbering.
    class WithRowIndex < Node
      getter input : Node
      getter name : String
      getter offset : Int32

      def initialize(@input : Node, @name : String, @offset : Int32 = 0)
      end

      def schema : Arrow::Schema
        index = Arrow::Field.new(@name, Arrow::DataType.uint32, false)
        Arrow::Schema.new([index] + @input.schema.fields.to_a, @input.schema.metadata)
      end

      def children : Array(Node)
        [@input]
      end

      def rebuild(children : Array(Node)) : Node
        WithRowIndex.new(children[0], @name, @offset)
      end

      def execute : DataFrame
        @input.execute.with_row_index(@name, @offset)
      end

      def describe(io : IO, indent : Int) : Nil
        line(io, indent, "WithRowIndex #{@name.inspect} offset=#{@offset}")
        describe_children(io, indent)
      end
    end

    # Drops duplicate rows by key.
    class Distinct < Node
      getter input : Node
      getter keys : Array(String)
      getter slice : Slice?

      def initialize(@input : Node, @keys : Array(String), @slice : Slice? = nil)
      end

      def schema : Arrow::Schema
        @input.schema
      end

      def children : Array(Node)
        [@input]
      end

      def rebuild(children : Array(Node)) : Node
        Distinct.new(children[0], @keys, @slice)
      end

      def with_slice(slice : Slice) : Distinct
        Distinct.new(@input, @keys, slice)
      end

      def execute : DataFrame
        distinct = @input.execute.distinct(@keys)
        slice = @slice
        slice ? distinct.slice(slice.offset, slice.count) : distinct
      end

      def describe(io : IO, indent : Int) : Nil
        line(io, indent, "Distinct [#{@keys.join(", ")}]")
        if slice = @slice
          line(io, indent + 1, "slice: offset=#{slice.offset} count=#{slice.count}")
        end
        describe_children(io, indent)
      end
    end

    # Keeps the last `count` rows. A trailing window cannot be pushed into a
    # scan, because the row count is not known until the source has run.
    class Tail < Node
      getter input : Node
      getter count : Int32

      def initialize(@input : Node, @count : Int32)
      end

      def schema : Arrow::Schema
        @input.schema
      end

      def children : Array(Node)
        [@input]
      end

      def rebuild(children : Array(Node)) : Node
        Tail.new(children[0], @count)
      end

      def execute : DataFrame
        @input.execute.tail(@count)
      end

      def describe(io : IO, indent : Int) : Nil
        line(io, indent, "Tail #{@count}")
        describe_children(io, indent)
      end
    end

    # Keeps a window of rows.
    class Limit < Node
      getter input : Node
      getter offset : Int32
      getter count : Int32

      def initialize(@input : Node, @offset : Int32, @count : Int32)
      end

      def schema : Arrow::Schema
        @input.schema
      end

      def children : Array(Node)
        [@input]
      end

      def rebuild(children : Array(Node)) : Node
        Limit.new(children[0], @offset, @count)
      end

      def execute : DataFrame
        @input.execute.slice(@offset, @count)
      end

      def describe(io : IO, indent : Int) : Nil
        line(io, indent, "Limit offset=#{@offset} count=#{@count}")
        describe_children(io, indent)
      end
    end
  end
end
