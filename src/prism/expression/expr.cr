require "set"

module Prism
  # A value produced by expression evaluation: a full column chunk, or a
  # length-1 array standing in for a broadcast scalar.
  #
  # Representing literals as scalars lets Arrow's kernels broadcast them
  # natively, so `col("price") * 2` does not build an n-element array of 2s.
  #
  # Note: `Arrow::Scalar(T)` cannot appear in a union without its type argument
  # (Crystal rejects a bare generic virtual type there), hence the explicit
  # `Scalar(Arrow::ArrayBase)`.
  alias Datum = Arrow::ArrayBase | Arrow::Scalar(Arrow::ArrayBase)

  # Everything an expression needs to evaluate: one chunk of rows, plus the
  # per-execution caches shared across chunks.
  class EvalContext
    getter batch : Arrow::RecordBatch
    getter types : TypeCache

    # The state the verb shares across the chunks it evaluates, and this chunk's
    # position in the frame. Both are empty for a caller that evaluates one
    # batch in isolation; `chunk_index` is also nil for a *derived* batch (a
    # group slice, a sorted batch) even when a state is available, because such
    # a batch is not one of the frame's chunks.
    getter state : EvalState?
    getter chunk_index : Int32?

    @duplicates : Set(String)
    @computed : Hash(String, Datum)?

    # `types`, `duplicates` and `state` are built once per verb call and shared
    # by every chunk's context; omitting them makes a context that owns its own
    # caches and fills each chunk on its own.
    def initialize(
      @batch : Arrow::RecordBatch,
      types : TypeCache? = nil,
      duplicates : Set(String)? = nil,
      @state : EvalState? = nil,
      @chunk_index : Int32? = nil,
    )
      @types = types || TypeCache.new(@batch.schema)
      @duplicates = duplicates || Set(String).new
      @computed = @duplicates.empty? ? nil : {} of String => Datum
    end

    def row_count : Int32
      @batch.num_rows
    end

    def schema : Arrow::Schema
      @batch.schema
    end

    # Returns a column chunk, raising `Prism::ColumnNotFound` when absent.
    def column(name : String) : Arrow::ArrayBase
      @batch[name]? || raise ColumnNotFound.new(name, @batch.column_names)
    end

    # Evaluates `expr`, memoizing subexpressions that occur more than once in
    # this execution. Nodes call this for their children, so a repeated subtree
    # is computed once per chunk rather than once per occurrence.
    def evaluate(expr : Expr) : Datum
      memo = @computed
      return expr.eval(self) unless memo

      key = expr.key
      return expr.eval(self) unless @duplicates.includes?(key)

      cached = memo[key]?
      return cached if cached

      value = expr.eval(self)
      memo[key] = value
      value
    end

    # Coercion dtype for a binary operation, resolved once per execution.
    def coercion_target(left : Expr, right : Expr) : Arrow::DataType
      @types.coercion_target(left, right)
    end
  end

  # State one verb call shares across the chunks it evaluates.
  #
  # Almost every expression is element-wise: `eval` sees one chunk and needs
  # nothing else. Two things cannot be. `fill_null(strategy: :forward)` borrows
  # the last valid value, which may live in an earlier chunk; `:backward` may
  # borrow from a later one. The verbs build one of these per call — beside
  # `TypeCache` and the CSE key set — so a node can reach the frame's other
  # chunks without the frame itself.
  #
  # A node may only use it when its context reports a `chunk_index`. A derived
  # batch (a group slice, a sorted batch) has none, so it is filled within
  # itself: two groups are not one column.
  class EvalState
    getter batches : Array(Arrow::RecordBatch)

    @types : TypeCache
    @duplicates : Set(String)
    @carry = {} of String => Arrow::ArrayBase
    @filled = {} of String => Array(Arrow::ArrayBase)

    def initialize(
      @batches : Array(Arrow::RecordBatch),
      @types : TypeCache,
      @duplicates : Set(String),
    )
    end

    # The last output chunk of a streaming expression.
    def carry(key : String) : Arrow::ArrayBase?
      @carry[key]?
    end

    def carry(key : String, chunk : Arrow::ArrayBase) : Arrow::ArrayBase
      @carry[key] = chunk
    end

    # The per-chunk output of an expression that needs the whole column, once it
    # has been computed.
    def filled(key : String) : Array(Arrow::ArrayBase)?
      @filled[key]?
    end

    def store(key : String, chunks : Array(Arrow::ArrayBase)) : Array(Arrow::ArrayBase)
      @filled[key] = chunks
    end

    # The already-computed chunk of a whole-column expression, if this execution
    # has one. A node asks *before* evaluating its operand: the first evaluation
    # computes every chunk, and the rest of the frame must not recompute an
    # operand it is about to throw away.
    def cached_chunk(key : String, index : Int32) : Arrow::ArrayBase?
      @filled[key]?.try(&.[index])
    end

    # `operand`'s chunks for every frame chunk, so one kernel call can see the
    # whole column. `current` is reused at `index`, which is the chunk the
    # caller already evaluated.
    def chunks_of(operand : Expr, index : Int32, current : Arrow::ArrayBase) : Arrow::ChunkedArray
      chunks = @batches.map_with_index do |batch, position|
        next current if position == index

        ctx = EvalContext.new(batch, @types, @duplicates, self, position)
        Datums.array(ctx.evaluate(operand), ctx)
      end

      Arrow::ChunkedArray.new(chunks, current.data_type)
    end

    # One array from a chunked column, for the kernels that need every row at
    # once (`Arrow.rank`, a shift that borrows from later rows). `Arrow.concat`
    # copies, so a single-chunk column is used as it is.
    def self.consolidate(column : Arrow::ChunkedArray) : Arrow::ArrayBase
      chunks = column.chunks
      return chunks[0] if chunks.size == 1

      Arrow.concat(chunks)
    end
  end

  # Helpers for turning datums into arrays, shared by expression nodes.
  module Datums
    extend self

    # Arrays pass through untouched; scalars are broadcast to the row count.
    def array(datum : Datum, ctx : EvalContext) : Arrow::ArrayBase
      case value = datum
      when Arrow::ArrayBase
        value
      else
        broadcast(value.array.as(Arrow::ArrayBase), ctx.row_count)
      end
    end

    # Materializes a length-1 array to `count` rows by gathering its first row.
    def broadcast(array : Arrow::ArrayBase, count : Int32) : Arrow::ArrayBase
      return array if array.len == count

      indices = Arrow::PrimitiveArray(UInt32).from_values(
        Array(UInt32).new(count, 0_u32)
      )
      Arrow.take(array, indices)
    end

    # Narrows a datum to a boolean array, broadcasting scalars.
    def boolean_array(datum : Datum, ctx : EvalContext) : Arrow::BooleanArray
      array = array(datum, ctx)
      return array.as(Arrow::BooleanArray) if array.data_type.kind.boolean?

      raise DtypeError.new("expected a boolean expression, got #{array.data_type}")
    end

    # A constant boolean column, as a bitmap. Costs n/8 bytes, not n.
    def constant_boolean(value : Bool, ctx : EvalContext) : Arrow::BooleanArray
      buffer = if value
                 Arrow::BooleanBuffer.new_set(ctx.row_count)
               else
                 Arrow::BooleanBuffer.new_unset(ctx.row_count)
               end
      Arrow::BooleanArray.new(buffer)
    end

    # Row-aligned selection: `truthy` where `mask` is true, `falsy` otherwise.
    #
    # Uses `Arrow.zip`, not `Arrow.merge`: merge consumes its inputs *compacted*
    # (only true rows from `truthy`, in order), which silently drops rows when
    # filling nulls. zip requires full-length arrays or scalars, which is what
    # an expression produces.
    #
    # The union is narrowed explicitly because Arrow's `zip_datum` resolves
    # overloads against static types and rejects a union argument.
    def zip(
      mask : Arrow::BooleanArray,
      truthy : Datum,
      falsy : Datum,
    ) : Arrow::ArrayBase
      case yes = truthy
      when Arrow::ArrayBase
        case no = falsy
        when Arrow::ArrayBase then Arrow.zip(mask, yes, no)
        else                       Arrow.zip(mask, yes, no)
        end
      else
        case no = falsy
        when Arrow::ArrayBase then Arrow.zip(mask, yes, no)
        else                       Arrow.zip(mask, yes, no)
        end
      end
    end
  end

  # An immutable, inspectable column operation.
  #
  # - `key` is the canonical string form, used for structural comparison,
  #   deduplication, and `explain` output.
  # - `dtype` is total: it reports the output type without reading any data.
  # - `nullable?` is total too, and answers the same question for nullability:
  #   can a value this expression produces be null? It is the *only* place that
  #   question is answered, so an eager verb and the plan node mirroring it
  #   cannot disagree about a column's schema.
  # - `eval` sees one chunk and never mutates its inputs. The one exception reads
  #   neighbouring rows through the `EvalState` its context carries
  #   (`FillNullStrategy`), which keeps it a function of the frame, not of the
  #   chunk.
  #
  # Expressions are classes, not structs, because nodes contain other nodes;
  # a struct hierarchy with recursive members would not compile.
  abstract class Expr
    abstract def key : String

    abstract def dtype(schema : Arrow::Schema) : Arrow::DataType

    abstract def eval(ctx : EvalContext) : Datum

    # Whether this expression's output can hold a null.
    #
    # The default is `true`: unknown nodes are assumed to produce nulls, which
    # is always a safe claim for an Arrow field. Nodes narrow it when they can
    # prove otherwise, and the rules are structural — a null can only come from
    # an operand (or from a node that fills, predicates, or chooses):
    #
    # - `Col` reports its field's own flag, `Lit` is null only for `nil`;
    # - arithmetic, comparison, `neg` and `not` propagate their operands'
    #   nulls and introduce none (`arrow-cr` raises on overflow and division by
    #   zero instead of nulling);
    # - `is_null`/`is_not_null` never null, and `cast` keeps its operand's flag
    #   because `Prism::Coerce.cast_exact` refuses to invent nulls;
    # - `fill_null` is as nullable as its replacement, `coalesce` is non-null as
    #   soon as one operand is, and `if_else` is as nullable as its branches.
    #
    # Aggregations keep the default: a group's `sum` or `first` of a nullable
    # column is null, and the one conservative answer is cheaper than twelve
    # precise ones (§17).
    def nullable?(schema : Arrow::Schema) : Bool
      true
    end

    # Child expressions, in evaluation order. Used by `Prism::Cse`.
    def children : Array(Expr)
      [] of Expr
    end

    # Column names this expression reads, in first-seen order, deduplicated.
    def columns : Array(String)
      [] of String
    end

    # True for a constant. Used to choose which side of an operation to cast
    # (see `Prism::Coerce.target`).
    def literal? : Bool
      false
    end

    # Structural equality. Never use `==` for this: on an `Expr` it builds a
    # comparison expression (see the operator overloads).
    def same_as?(other : Expr) : Bool
      key == other.key
    end

    # Whether a row's value depends only on that row's inputs.
    #
    # True for arithmetic, comparisons, the string and temporal kernels, `is_null`
    # and friends. False for the three nodes that read neighbouring rows —
    # `Shift` (and therefore `diff`), `FillNullStrategy` and `Rank` — because
    # their answer for a row comes from another row.
    #
    # This is the rule predicate pushdown and the Parquet reader follow: a
    # predicate that is not element-wise can only be evaluated on the whole
    # column, so it stays in a `Filter` above the scan instead of being handed to
    # a reader that sees a subset of rows (and a subset of columns) at a time.
    #
    # Derived from `children`, so a composite is honest without restating the
    # rule per node: `col("x").shift(1) > 2` is a comparison, and its `element_wise?`
    # is false because one operand is.
    def element_wise? : Bool
      children.all?(&.element_wise?)
    end

    # The first subexpression that reads neighbouring rows, for an error that
    # names what cannot be pushed rather than only that something cannot.
    def non_element_wise : Expr?
      return nil if element_wise?

      children.each do |child|
        found = child.non_element_wise
        return found if found
      end

      self
    end
  end

  # The field an expression produces when it becomes a column.
  #
  # One rule, shared by every verb that builds a schema from expressions —
  # `select`, `with_column`, `cast` and `fill_null` eagerly, and the `Select`
  # and `WithColumn` plan nodes that mirror them — so the same pipeline cannot
  # report two schemas. Before this existed, `cast` and the frame-wide
  # `fill_null` went through `select` and came out nullable while the eager verb
  # preserved the input field, and `concat` refused to stack the two results.
  #
  # A bare column keeps its own field, metadata included, because a projection
  # is the same column; `name` covers the alias/rename case. Any other
  # expression takes its dtype and nullability from the expression, and since
  # `nullable?` is the only nullability rule, an eager verb and its plan node
  # agree by construction.
  def self.output_field(expr : Expr, name : String, schema : Arrow::Schema) : Arrow::Field
    source = case expr
             when Alias then expr.operand
             else            expr
             end

    if source.is_a?(Col)
      field = schema.fields.find_field(source.name)
      raise ColumnNotFound.new(source.name, schema.fields.map(&.name)) unless field
      return field if field.name == name

      # `with_name` returns a copy, so the input schema is untouched (C16).
      return field.with_name(name)
    end

    Arrow::Field.new(name, expr.dtype(schema), expr.nullable?(schema))
  end
end
