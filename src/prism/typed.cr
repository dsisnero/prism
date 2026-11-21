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

    # Whether a column of `dtype` decodes to `T` through
    # `Prism::Values.extract`, which is the rule `from_dataframe` validates with.
    #
    # It is deliberately wider than `dtype_for`: a declaration is *canonical*
    # (one Arrow dtype per Crystal type, for building an empty frame), while a
    # row decodes several encodings into the same type — every string encoding is
    # a `String`, every binary one is `Bytes`, and every timestamp, date and time
    # dtype is a `Time`. Rows already cast with `.as(T?)`, so an exact-dtype check
    # rejected frames whose rows would have read fine.
    {% for name, kind in {
                           "Int8"    => "int8",
                           "Int16"   => "int16",
                           "Int32"   => "int32",
                           "Int64"   => "int64",
                           "UInt8"   => "uint8",
                           "UInt16"  => "uint16",
                           "UInt32"  => "uint32",
                           "UInt64"  => "uint64",
                           "Float32" => "float32",
                           "Float64" => "float64",
                           "Bool"    => "boolean",
                         } %}
      def accepts?(type : {{name.id}}.class, dtype : Arrow::DataType) : Bool
        dtype.kind.{{kind.id}}?
      end
    {% end %}

    def accepts?(type : String.class, dtype : Arrow::DataType) : Bool
      dtype.string?
    end

    def accepts?(type : Bytes.class, dtype : Arrow::DataType) : Bool
      dtype.binary?
    end

    # `duration` and `interval` are excluded: those decode to `Time::Span` and an
    # interval value, not a `Time`.
    def accepts?(type : Time.class, dtype : Arrow::DataType) : Bool
      case dtype.kind
      when .timestamp?, .date32?, .date64?, .time32?, .time64? then true
      else                                                          false
      end
    end

    # The dtypes a declared type accepts, for an error that says what was wanted
    # rather than only what arrived.
    def accepted(type : String.class) : String
      "utf8, large_utf8 or utf8_view"
    end

    def accepted(type : Bytes.class) : String
      "binary, large_binary, binary_view or fixed_size_binary"
    end

    def accepted(type : Time.class) : String
      "timestamp, date32, date64, time32 or time64"
    end

    def accepted(type : T.class) : String forall T
      dtype_for(T).to_s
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
  # The first parameter is named `schema`, not `name`: a macro parameter called
  # `name` collides with a field of that name and fails to compile (C8).
  macro define_schema(schema, **fields)
  {% if fields.empty? %}
    {% raise "Prism.define_schema #{schema} needs at least one field" %}
  {% end %}

  struct {{schema}}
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

    # Wraps a frame whose columns decode to the declared types.
    #
    # Columns are matched **by name**, never by position, and columns the schema
    # does not name are kept — a typed frame is a view over the frame, not a
    # conversion (Kotlin DataFrame's `convertTo` with `ExcessiveColumns.Keep`).
    # A declared field that is missing, or whose column decodes to a different
    # Crystal type, raises `Prism::DtypeError` naming the field; the column's
    # exact Arrow dtype is not required, because `Typed.accepts?` follows what a
    # row actually reads.
    def self.from_dataframe(frame : ::Prism::DataFrame) : Frame
      {% for field, type in fields %}
        name_{{field.id}} = {{field.id.stringify}}
        actual_{{field.id}} = frame.schema.fields.find_field(name_{{field.id}})
        unless actual_{{field.id}} &&
               ::Prism::Typed.accepts?({{type}}, actual_{{field.id}}.not_nil!.data_type)
          found = actual_{{field.id}} ? actual_{{field.id}}.not_nil!.data_type.to_s : "missing"
          raise ::Prism::DtypeError.new(
            "field #{name_{{field.id}}.inspect} expects a {{type}} column " \
            "(#{::Prism::Typed.accepted({{type}})}), got #{found}",
          )
        end
      {% end %}

      Frame.new(frame)
    end

    # Typed view over a frame whose schema matches this declaration.
    #
    # The shared verbs come from `Prism::TypedVerbs`; only the per-field
    # accessors are generated here.
    struct Frame
      include ::Prism::TypedVerbs({{schema}})

      getter frame : ::Prism::DataFrame
      getter fields : {{schema}}

      def initialize(@frame : ::Prism::DataFrame)
        @fields = {{schema}}.new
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
