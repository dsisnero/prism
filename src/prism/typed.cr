module Prism
  # Type mapping for `Prism.define_schema`.
  #
  # Declaring a field's Crystal type is what makes the generated accessors typed;
  # the Arrow dtype is derived here so a typo such as `id: Int65` fails to
  # compile instead of producing a mismatched schema.
  module Typed
    extend self

    # Crystal type -> Arrow dtype used by a schema declaration.
    def dtype_for(type : Int8.class) : Arrow::DataType
      Arrow::DataType.int8
    end

    def dtype_for(type : Int16.class) : Arrow::DataType
      Arrow::DataType.int16
    end

    def dtype_for(type : Int32.class) : Arrow::DataType
      Arrow::DataType.int32
    end

    def dtype_for(type : Int64.class) : Arrow::DataType
      Arrow::DataType.int64
    end

    def dtype_for(type : UInt8.class) : Arrow::DataType
      Arrow::DataType.uint8
    end

    def dtype_for(type : UInt16.class) : Arrow::DataType
      Arrow::DataType.uint16
    end

    def dtype_for(type : UInt32.class) : Arrow::DataType
      Arrow::DataType.uint32
    end

    def dtype_for(type : UInt64.class) : Arrow::DataType
      Arrow::DataType.uint64
    end

    def dtype_for(type : Float32.class) : Arrow::DataType
      Arrow::DataType.float32
    end

    def dtype_for(type : Float64.class) : Arrow::DataType
      Arrow::DataType.float64
    end

    def dtype_for(type : Bool.class) : Arrow::DataType
      Arrow::DataType.boolean
    end

    def dtype_for(type : String.class) : Arrow::DataType
      Arrow::DataType.utf8
    end

    def dtype_for(type : Bytes.class) : Arrow::DataType
      Arrow::DataType.binary
    end

    # `Time` maps to a microsecond timestamp, matching `Prism::Literals`.
    def dtype_for(type : Time.class) : Arrow::DataType
      Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)
    end

    def dtype_for(type : T.class) : Arrow::DataType forall T
      {% raise "Prism.define_schema does not support #{T}; supported: Int8/16/32/64, UInt8/16/32/64, Float32/64, Bool, String, Bytes, Time" %}
    end

    # Reads a required field from a name-keyed row hash.
    #
    # A missing key is a schema mismatch, so it raises `Prism::DtypeError` naming
    # the field instead of a bare `KeyError`.
    def row_value(values : RowHash, name : String) : Value
      return values[name] if values.has_key?(name)

      raise DtypeError.new("row is missing field #{name.inspect}")
    end
  end

  # Verbs shared by every generated typed frame.
  #
  # `S` is the schema struct, whose properties are `Prism::Expr` field
  # references. These verbs live outside the macro because `def select` cannot
  # be written inside a macro body: the parser reads `select` as the
  # channel-select keyword and reports an unterminated macro.
  #
  # Schema-preserving verbs return `self`, so the generated frame type survives.
  # Verbs that change the schema return a plain `Prism::DataFrame`, because
  # Crystal cannot refine a return type through an arbitrary call (plan §4.1).
  module TypedVerbs(S)
    abstract def frame : ::Prism::DataFrame

    abstract def fields : S

    def schema : ::Arrow::Schema
      frame.schema
    end

    def row_count : Int64
      frame.row_count
    end

    def columns : Array(String)
      frame.column_names
    end

    def [](name : String | Symbol) : ::Prism::Series
      frame[name]
    end

    def filter(& : S -> ::Prism::Expr) : self
      self.class.new(frame.filter(yield fields))
    end

    def filter(expr : ::Prism::Expr) : self
      self.class.new(frame.filter(expr))
    end

    def select(& : S -> ::Prism::Expr) : ::Prism::DataFrame
      frame.select(yield(fields))
    end

    def select(*exprs : ::Prism::Expr) : ::Prism::DataFrame
      frame.select(exprs.map(&.as(::Prism::Expr)))
    end

    def sort_by(
      *keys : String | Symbol | ::Prism::SortKey,
      order : Symbol = :asc,
      nulls : Symbol = :last,
    ) : self
      self.class.new(frame.sort_by(*keys, order: order, nulls: nulls))
    end

    # `frame.top_n(...)` re-wrapped, so a typed frame stays typed through the
    # bounded sort; the rows are the same ones `sort_by(...).head(n)` keeps.
    def top_n(
      count : Int,
      *keys : String | Symbol | ::Prism::SortKey,
      order : Symbol = :desc,
      nulls : Symbol = :last,
    ) : self
      self.class.new(frame.top_n(count, *keys, order: order, nulls: nulls))
    end

    def head(count : Int) : self
      self.class.new(frame.head(count))
    end

    def limit(count : Int) : self
      self.class.new(frame.slice(0, count))
    end

    def slice(offset : Int, count : Int) : self
      self.class.new(frame.slice(offset, count))
    end

    def tail(count : Int) : self
      self.class.new(frame.tail(count))
    end

    # The row-removing verbs keep the declared schema, so they stay typed.
    # `fill_null` never changes a dtype (a replacement that does not fit raises),
    # and `remove`/`distinct`/`drop_nulls` only drop rows.

    def remove(expr : ::Prism::Expr) : self
      self.class.new(frame.remove(expr))
    end

    def remove(mask : ::Prism::Series) : self
      self.class.new(frame.remove(mask))
    end

    def remove(& : S -> ::Prism::Expr) : self
      self.class.new(frame.remove(yield fields))
    end

    def distinct : self
      self.class.new(frame.distinct)
    end

    def distinct(*names : String | Symbol) : self
      self.class.new(frame.distinct(*names))
    end

    def drop_nulls : self
      self.class.new(frame.drop_nulls)
    end

    def drop_nulls(*names : String | Symbol) : self
      self.class.new(frame.drop_nulls(*names))
    end

    def fill_null(value : ::Prism::LiteralInput) : self
      self.class.new(frame.fill_null(value))
    end

    def fill_null(values : Hash(String | Symbol, ::Prism::LiteralInput)) : self
      self.class.new(frame.fill_null(values))
    end

    def fill_null(*, strategy : ::Prism::FillStrategy | Symbol) : self
      self.class.new(frame.fill_null(strategy: strategy))
    end

    # Verbs that change the schema return a plain frame: the declaration no
    # longer describes the columns, so pretending it does would let the
    # per-field accessors read a column that is not the shape the schema
    # promised. `from_dataframe` is the way back in.

    def select(*names : String | Symbol) : ::Prism::DataFrame
      frame.select(*names)
    end

    def drop(*names : String | Symbol) : ::Prism::DataFrame
      frame.drop(*names)
    end

    def rename(from : String | Symbol, to : String | Symbol) : ::Prism::DataFrame
      frame.rename(from, to)
    end

    def rename(pairs : Hash(String | Symbol, String | Symbol)) : ::Prism::DataFrame
      frame.rename(pairs)
    end

    def cast(
      target : ::Arrow::DataType,
      *,
      strict : Bool = true,
      overflowing : Bool = false,
    ) : ::Prism::DataFrame
      frame.cast(target, strict: strict, overflowing: overflowing)
    end

    def cast(
      targets : Hash(String | Symbol, ::Arrow::DataType),
      *,
      strict : Bool = true,
      overflowing : Bool = false,
    ) : ::Prism::DataFrame
      frame.cast(targets, strict: strict, overflowing: overflowing)
    end

    def with_columns(**named) : ::Prism::DataFrame
      frame.with_columns(**named)
    end

    def with_columns(columns : Hash(String, ::Prism::Expr)) : ::Prism::DataFrame
      frame.with_columns(columns)
    end

    def group_by(
      *keys : String | Symbol | ::Prism::Expr,
      null_keys : Symbol = :first,
      maintain_order : Bool = true,
    ) : ::Prism::GroupBy
      frame.group_by(*keys, null_keys: null_keys, maintain_order: maintain_order)
    end

    # Joins another frame; the result's schema is the join's, so it comes back
    # untyped. A second typed frame has to be passed as `other.frame`.
    def join(
      other : ::Prism::DataFrame,
      *,
      on : String | Symbol | Enumerable | Nil = nil,
      left_on : String | Symbol | Enumerable | Nil = nil,
      right_on : String | Symbol | Enumerable | Nil = nil,
      how : Symbol = :inner,
      suffix : String = "_right",
      nulls_equal : Bool = false,
      coalesce : Bool? = nil,
    ) : ::Prism::DataFrame
      frame.join(
        other,
        on: on,
        left_on: left_on,
        right_on: right_on,
        how: how,
        suffix: suffix,
        nulls_equal: nulls_equal,
        coalesce: coalesce,
      )
    end

    def with_column(
      name : String | Symbol,
      expr : ::Prism::Expr,
    ) : ::Prism::DataFrame
      frame.with_column(name, expr)
    end

    def lazy : ::Prism::LazyFrame
      frame.lazy
    end

    def to_arrow : ::Arrow::RecordBatch
      frame.to_arrow
    end

    def each_batch(& : ::Arrow::RecordBatch ->) : Nil
      frame.each_batch { |batch| yield batch }
    end

    def to_s(io : IO) : Nil
      io << "TypedFrame(" << row_count << " rows)"
    end
  end

  # Declares a compile-time schema.
  #
  # ```
  # Prism.define_schema UserSchema, id: Int64, name: String, active: Bool
  #
  # typed = UserSchema.from_arrow(batch)
  # typed.filter(&.active).select(&.name)
  # typed.name # => Prism::Series
  # ```
  #
  # Generates:
  #
  # - `UserSchema.schema : Arrow::Schema` (and `SCHEMA`);
  # - `UserSchema.<field> : Prism::Expr` for composing verbs outside a block;
  # - `UserSchema.from_arrow(batch)` / `.from_dataframe(frame) : UserSchema::Frame`,
  #   which validate field names and dtypes and raise `Prism::DtypeError`;
  # - `UserSchema::Frame`, a typed view whose schema-preserving verbs keep the type
  #   and whose schema-changing verbs return a plain `Prism::DataFrame`.
  #
  # The first parameter is `__schema`, with a leading underscore, so no field a
  # caller could plausibly declare is swallowed by the macro's own parameter
  # list (a parameter named `schema` used to capture `schema: String`; see C8).
  # The remaining collisions — field names that are zero-argument methods of the
  # generated frame, where Crystal would reject the override — are reported up
  # front instead of as a macro-expansion error.
  macro define_schema(__schema, **fields)
  {% if fields.empty? %}
    {% raise "Prism.define_schema #{__schema} needs at least one field" %}
  {% end %}

  {% reserved = %w[frame fields schema row_count columns rows to_arrow lazy to_s distinct drop_nulls] %}
  {% for field, type in fields %}
    {% if reserved.includes?(field.id.stringify) %}
      {% raise "Prism.define_schema #{__schema}: field #{field.id.stringify} is reserved by the typed-frame API (frame, fields, schema, row_count, columns, rows, to_arrow, lazy, to_s, distinct, drop_nulls); rename the column" %}
    {% end %}
  {% end %}

  struct {{__schema}}
    SCHEMA = ::Arrow::Schema.new(::Arrow::Fields.from([
      {% for field, type in fields %}
        ::Arrow::Field.new(
          {{field.id.stringify}},
          ::Prism::Typed.dtype_for({{type}}),
          true,
        ),
      {% end %}
    ]))

    def self.schema : ::Arrow::Schema
      SCHEMA
    end

    {% for field, type in fields %}
      # Field expression, for composing verbs outside a block.
      def self.{{field.id}} : ::Prism::Expr
        ::Prism.col({{field.id.stringify}})
      end

      def {{field.id}} : ::Prism::Expr
        ::Prism.col({{field.id.stringify}})
      end
    {% end %}

    # A nominal row for this schema.
    #
    # Every field is nullable because `define_schema` declares each Arrow field
    # nullable, so a decoded row must be able to say "null" without lying. Values
    # are the same Crystal types `Prism::Value` produces for the declared Arrow
    # dtype (`Int64`, `String`, `Bool`, `Float64`, `Bytes`, `Time`), so a row is
    # a typed view of what `Prism::DataFrame#row` returns as a hash.
    struct Row
      {% for field, type in fields %}
        getter {{field.id}} : {{type}}?
      {% end %}

      def initialize(
        {% for field, type in fields %}
          @{{field.id}} : {{type}}?,
        {% end %}
      )
      end

      # Builds a row from a name-keyed hash, such as `Prism::DataFrame#row`.
      #
      # Raises `Prism::DtypeError` when a declared field is missing, and
      # `TypeCastError` when a value has the wrong Crystal type (a mismatch
      # `from_dataframe` would have rejected for a whole frame).
      def self.from_hash(values : ::Prism::RowHash) : Row
        new(
          {% for field, type in fields %}
            ::Prism::Typed.row_value(values, {{field.id.stringify}}).as({{type}}?),
          {% end %}
        )
      end

      # Field values as a name-keyed hash, matching `Prism::DataFrame#row`.
      def to_h : ::Prism::RowHash
        row = ::Prism::RowHash.new
        {% for field, type in fields %}
          row[{{field.id.stringify}}] = @{{field.id}}
        {% end %}
        row
      end
    end

    def self.from_arrow(batch : ::Arrow::RecordBatch) : Frame
      from_dataframe(::Prism.from_arrow(batch))
    end

    def self.from_dataframe(frame : ::Prism::DataFrame) : Frame
      SCHEMA.fields.each do |expected|
        actual = frame.schema.fields.find_field(expected.name)
        if actual.nil? || actual.data_type != expected.data_type
          found = actual ? actual.data_type.to_s : "missing"
          raise ::Prism::DtypeError.new(
            "field #{expected.name.inspect} expects #{expected.data_type}, got #{found}"
          )
        end
      end

      Frame.new(frame)
    end

    # Typed view over a frame whose schema matches this declaration.
    #
    # The shared verbs come from `Prism::TypedVerbs`; only the per-field
    # accessors are generated here.
    struct Frame
      include ::Prism::TypedVerbs({{__schema}})

      getter frame : ::Prism::DataFrame
      getter fields : {{__schema}}

      def initialize(@frame : ::Prism::DataFrame)
        @fields = {{__schema}}.new
      end

      {% for field, type in fields %}
        def {{field.id}} : ::Prism::Series
          @frame[{{field.id.stringify}}]
        end
      {% end %}

      # Edge: yields one nominal `Row` per row, batch by batch.
      #
      # Columns are materialized once per batch and rows are read out of those
      # arrays, so streaming a frame costs one chunk of values at a time rather
      # than the whole frame.
      def each_row(& : Row ->) : Nil
        @frame.each_batch do |batch|
          {% for field, type in fields %}
            values_{{field.id}} = ::Prism::Values.extract(batch[{{field.id.stringify}}])
          {% end %}

          batch.num_rows.times do |index|
            yield Row.new(
              {% for field, type in fields %}
                values_{{field.id}}[index].as({{type}}?),
              {% end %}
            )
          end
        end
      end

      # Edge: every row as a nominal `Row`.
      #
      # ```
      # typed.rows.map(&.salary)
      # ```
      def rows : Array(Row)
        out = [] of Row
        each_row { |row| out << row }
        out
      end

      # Edge: one row by position; raises `IndexError` when out of range.
      #
      # Delegates to `Prism::DataFrame#row` and re-types it, so the dynamic and
      # nominal views agree on ordering, nulls and bounds checks.
      def row(index : Int) : Row
        Row.from_hash(@frame.row(index))
      end
    end
  end
end
end
