require "../spec_helper"

include Prism::DSL

Prism.define_schema UserSchema,
  id: Int64,
  name: String,
  active: Bool,
  salary: Float64

# A second declaration pins the remaining supported types, so typed rows prove
# each Crystal type maps to the Arrow dtype it claims (and back).
Prism.define_schema MetricSchema,
  at: Time,
  blob: Bytes,
  small: Int32,
  ratio: Float32

# Numeric only, so the all-columns `cast` has somewhere to go.
Prism.define_schema NumbersSchema,
  a: Int32,
  b: Float64

private def user_batch : Arrow::RecordBatch
  Arrow::RecordBatch.from_columns({
    id:     Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64]),
    name:   Arrow::StringArray.from_nullable(["ann", "bob", nil]),
    active: Arrow::BooleanArray.from_values([true, false, true]),
    salary: Arrow::Float64Array.from_nullable([100.0, 200.0, nil]),
  })
end

private def typed_users : UserSchema::Frame
  UserSchema.from_arrow(user_batch)
end

describe Prism::Typed do
  describe "define_schema" do
    it "builds the Arrow schema from the declared fields" do
      schema = UserSchema.schema

      schema.fields.map(&.name).should eq(["id", "name", "active", "salary"])
      schema.fields.map(&.data_type).should eq([
        Arrow::DataType.int64,
        Arrow::DataType.utf8,
        Arrow::DataType.boolean,
        Arrow::DataType.float64,
      ])
    end

    it "wraps a record batch" do
      typed = typed_users

      typed.row_count.should eq(3)
      typed.columns.should eq(["id", "name", "active", "salary"])
      typed.to_arrow.should eq(user_batch)
    end

    it "wraps a data frame" do
      UserSchema.from_dataframe(Prism.from_arrow(user_batch)).row_count.should eq(3)
    end

    it "rejects a frame that does not match the schema" do
      other = Prism.from_columns({id: Arrow::StringArray.from_values(["x"])})

      expect_raises(Prism::DtypeError, /id/) { UserSchema.from_dataframe(other) }
    end

    it "rejects a frame with a matching name but wrong dtype" do
      other = Prism.from_columns({id: Arrow::StringArray.from_values(["x"])})

      expect_raises(Prism::DtypeError, /Int64/) { UserSchema.from_dataframe(other) }
    end
  end

  describe "typed accessors" do
    it "returns a series per field" do
      typed = typed_users

      typed.salary.to_a.should eq([100.0, 200.0, nil])
      typed.name.to_a.should eq(["ann", "bob", nil])
      typed.active.to_a.should eq([true, false, true])
    end

    it "exposes field expressions for composing verbs" do
      UserSchema.salary.should be_a(Prism::Expr)
      UserSchema.salary.key.should eq("col:salary")
    end
  end

  describe "typed verbs" do
    it "selects with a field reference" do
      selected = typed_users.select(&.salary)

      selected.column_names.should eq(["salary"])
      selected["salary"].to_a.should eq([100.0, 200.0, nil])
    end

    it "selects several fields through the schema" do
      selected = typed_users.select(UserSchema.active, UserSchema.name)

      selected.column_names.should eq(["active", "name"])
    end

    it "filters rows with a field reference" do
      filtered = typed_users.filter(&.active)

      filtered.row_count.should eq(2)
      filtered.id.to_a.should eq([1_i64, 3_i64])
    end

    it "filters with a composed expression" do
      filtered = typed_users.filter(UserSchema.salary > lit(150.0))

      filtered.id.to_a.should eq([2_i64])
    end

    it "keeps the typed frame through schema-preserving verbs" do
      typed = typed_users

      typed.head(2).row_count.should eq(2)
      typed.head(2).id.to_a.should eq([1_i64, 2_i64])
      typed.sort_by("salary", order: :desc).id.to_a.first.should eq(2_i64)
      typeof(typed.head(2)).to_s.should eq("UserSchema::Frame")

      # The bounded sort keeps the frame typed and the same rows.
      top = typed.top_n(2, "salary")
      typeof(top).to_s.should eq("UserSchema::Frame")
      top.id.to_a.should eq(typed.sort_by("salary", order: :desc).head(2).id.to_a)
    end

    it "returns a plain DataFrame when the schema changes" do
      extended = typed_users.with_column("bonus", UserSchema.salary * lit(0.1))

      extended.column_names.should eq(["id", "name", "active", "salary", "bonus"])
      typeof(extended).to_s.should eq("Prism::DataFrame")
    end

    it "re-enters the typed layer with from_dataframe" do
      extended = typed_users.with_column("bonus", UserSchema.salary * lit(0.1))
      # A superset is accepted: every declared field is present and typed.
      UserSchema.from_dataframe(extended).row_count.should eq(3)

      # A frame missing a declared field is rejected.
      narrowed = extended.select("id", "name", "active")
      expect_raises(Prism::DtypeError, /salary/) do
        UserSchema.from_dataframe(narrowed)
      end
    end

    it "exposes the underlying frame and lazy plan" do
      typed = typed_users

      typed.frame.should be_a(Prism::DataFrame)
      typed.lazy.should be_a(Prism::LazyFrame)
      typed.lazy.filter(UserSchema.active).collect.row_count.should eq(2)
    end
  end

  describe "verb parity with DataFrame" do
    it "keeps the typed frame through the row-selecting verbs" do
      typed = typed_users

      tail = typed.tail(2)
      typeof(tail).to_s.should eq("UserSchema::Frame")
      tail.id.to_a.should eq(typed.frame.tail(2)["id"].to_a)

      distinct = typed.distinct
      typeof(distinct).to_s.should eq("UserSchema::Frame")
      distinct.id.to_a.should eq(typed.frame.distinct["id"].to_a)

      kept = typed.drop_nulls("name")
      typeof(kept).to_s.should eq("UserSchema::Frame")
      kept.id.to_a.should eq(typed.frame.drop_nulls("name")["id"].to_a)

      removed = typed.remove(&.active)
      typeof(removed).to_s.should eq("UserSchema::Frame")
      removed.id.to_a.should eq(typed.frame.remove(UserSchema.active)["id"].to_a)

      removed_mask = typed.remove(typed.active)
      removed_mask.id.to_a.should eq(removed.id.to_a)
    end

    it "fills nulls and stays typed" do
      typed = typed_users

      filled = typed.fill_null({"salary" => 0.0})
      typeof(filled).to_s.should eq("UserSchema::Frame")
      filled.salary.to_a.should eq([100.0, 200.0, 0.0])

      carried = typed.fill_null(strategy: :forward)
      typeof(carried).to_s.should eq("UserSchema::Frame")
      carried.salary.to_a.should eq(typed.frame.fill_null(strategy: :forward)["salary"].to_a)
    end

    it "exposes the schema-changing verbs as plain frames" do
      typed = typed_users

      dropped = typed.drop("salary")
      typeof(dropped).to_s.should eq("Prism::DataFrame")
      dropped.should eq(typed.frame.drop("salary"))
      dropped.column_names.should eq(["id", "name", "active"])

      renamed = typed.rename({"name" => "label"})
      typeof(renamed).to_s.should eq("Prism::DataFrame")
      renamed.should eq(typed.frame.rename({"name" => "label"}))
      typed.rename("id", "key").column_names.first.should eq("key")

      casted = typed.cast({"id" => Arrow::DataType.int32})
      casted.should eq(typed.frame.cast({"id" => Arrow::DataType.int32}))
      casted.dtypes["id"].should eq(Arrow::DataType.int32)

      numbers = NumbersSchema.from_dataframe(Prism.from_columns({
        a: Arrow::Int32Array.from_values([1_i32]),
        b: Arrow::Float64Array.from_values([2.0]),
      }))
      numbers.cast(Arrow::DataType.float64).dtypes["a"].should eq(Arrow::DataType.float64)
      # The cast modes pass through the typed view like the frame's.
      numbers.cast(Arrow::DataType.int8, overflowing: true).dtypes["a"].should eq(Arrow::DataType.int8)
      numbers.cast({"a" => Arrow::DataType.int8}, strict: false).dtypes["a"].should eq(Arrow::DataType.int8)

      extended = typed.with_columns(bonus: UserSchema.salary * lit(0.1))
      typeof(extended).to_s.should eq("Prism::DataFrame")
      extended.should eq(typed.frame.with_columns(bonus: UserSchema.salary * lit(0.1)))
      extended.column_names.last.should eq("bonus")

      selected = typed.select("id", "salary")
      typeof(selected).to_s.should eq("Prism::DataFrame")
      selected.should eq(typed.frame.select("id", "salary"))
    end

    it "groups and joins through the typed view" do
      typed = typed_users

      grouped = typed.group_by("active")
      grouped.aggregate(n: col("id").count).should eq(
        typed.frame.group_by("active").aggregate(n: col("id").count)
      )

      joined = typed.join(typed.frame, on: "id")
      joined.should eq(typed.frame.join(typed.frame, on: "id"))
      joined.row_count.should eq(3)
    end
  end

  describe "typed rows" do
    it "materializes one nominal row per row, with typed fields" do
      rows = typed_users.rows

      rows.size.should eq(3)
      rows.first.should be_a(UserSchema::Row)
      rows.first.id.should eq(1_i64)
      rows.first.name.should eq("ann")
      rows.first.active.should be_true
      rows.first.salary.should eq(100.0)
    end

    it "keeps nulls as nil in typed fields" do
      row = typed_users.rows.last

      row.name.should be_nil
      row.salary.should be_nil
      row.active.should be_true
    end

    it "streams rows in order across chunk boundaries" do
      batches = [user_batch.slice(0, 2), user_batch.slice(2, 1)]
      typed = UserSchema.from_dataframe(Prism.from_batches(batches))
      ids = [] of Int64?

      typed.each_row { |row| ids << row.id }

      ids.should eq([1_i64, 2_i64, 3_i64])
    end

    it "reads one row by position and re-types the dynamic row" do
      row = typed_users.row(1)

      row.should eq(UserSchema::Row.new(2_i64, "bob", false, 200.0))
      row.to_h.should eq(typed_users.frame.row(1))
    end

    it "raises IndexError outside the frame" do
      expect_raises(IndexError, /row 3/) { typed_users.row(3) }
    end

    it "has no rows when the frame has no chunks" do
      typed = UserSchema.from_dataframe(
        Prism.from_batches([] of Arrow::RecordBatch, schema: UserSchema.schema)
      )

      typed.rows.should be_empty
    end

    it "compares and hashes structurally, so rows work in sets" do
      rows = typed_users.rows

      rows[0].should eq(UserSchema::Row.new(1_i64, "ann", true, 100.0))
      rows[0].should_not eq(rows[1])
      rows.uniq.size.should eq(3)
    end

    it "rebuilds a row from a name-keyed hash" do
      hash = typed_users.frame.row(0)

      UserSchema::Row.from_hash(hash).should eq(typed_users.rows[0])
    end

    it "names a missing field instead of raising KeyError" do
      partial = Prism::RowHash.new
      partial["id"] = 1_i64
      partial["name"] = "ann"
      partial["active"] = true

      expect_raises(Prism::DtypeError, /salary/) do
        UserSchema::Row.from_hash(partial)
      end
    end

    it "decodes every declared dtype to its Crystal value" do
      micros = 1_700_000_000_000_000_i64
      batch = Arrow::RecordBatch.from_columns({
        at: Arrow::PrimitiveArray(Int64).from_values([micros, micros])
          .with_data_type(Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)),
        blob:  Arrow::BinaryArray.from_nullable([Bytes[1_u8, 2_u8], nil]),
        small: Arrow::Int32Array.from_values([7_i32, 8_i32]),
        ratio: Arrow::Float32Array.from_nullable([1.5_f32, nil]),
      })
      typed = MetricSchema.from_arrow(batch)

      first = typed.rows.first
      first.at.should eq(Time.unix(1_700_000_000))
      first.blob.should eq(Bytes[1_u8, 2_u8])
      first.small.should eq(7_i32)
      first.ratio.should eq(1.5_f32)

      # Nulls survive the typed decode unchanged.
      last = typed.rows.last
      last.blob.should be_nil
      last.ratio.should be_nil
      last.small.should eq(8_i32)
    end
  end

  describe "compile-time safety" do
    # Only defined when explicitly enabled: it shells out to `crystal build`,
    # which re-analyses the whole dependency graph.
    if ENV["PRISM_COMPILE_SPECS"]?
      it "fails to compile a misspelt field" do
        path = SpecPaths.temp("compile_fail.cr")
        File.write(path, <<-CRYSTAL)
          require "../src/prism"

          Prism.define_schema UserSchema, id: Int64, salary: Float64

          frame = Prism.from_columns({
            id:     Arrow::Int64Array.from_values([1_i64]),
            salary: Arrow::Float64Array.from_values([1.0]),
          })
          UserSchema.from_arrow(frame.to_arrow).select(&.salry)
          CRYSTAL

        output = `crystal build --no-codegen #{path} 2>&1`
        $?.success?.should be_false
        output.should contain("salry")
      end

      it "rejects a field name the typed-frame API already uses" do
        path = SpecPaths.temp("compile_fail_reserved.cr")
        File.write(path, <<-CRYSTAL)
          require "../src/prism"

          Prism.define_schema BadSchema, id: Int64, schema: String
          CRYSTAL

        output = `crystal build --no-codegen #{path} 2>&1`
        $?.success?.should be_false
        output.should contain(%(field "schema" is reserved by the typed-frame API))
      end
    end
  end
end
