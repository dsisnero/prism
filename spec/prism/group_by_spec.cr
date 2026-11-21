require "../spec_helper"

include Prism::DSL

# Discovery order of `region` is west, east — deliberately not alphabetical, so
# `maintain_order` and sorted output can be told apart.
private def group_batch : Arrow::RecordBatch
  Arrow::RecordBatch.from_columns({
    region:   Arrow::StringArray.from_nullable(["west", "east", "west", "east", "west"]),
    category: Arrow::StringArray.from_values(["a", "a", "b", "b", "a"]),
    price:    Arrow::Float64Array.from_nullable([10.0, 20.0, 30.0, nil, 50.0]),
    qty:      Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64]),
  })
end

private def group_frame : Prism::DataFrame
  Prism.from_arrow(group_batch)
end

# A non-null column beside a nullable one, so an aggregate's flag can be traced to
# the operand it reduces.
private def typed_frame : Prism::DataFrame
  Prism.from_columns({
    key:  Arrow::StringArray.from_values(["a", "a", "b", "b"]),
    full: Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64]),
    gaps: Arrow::Int64Array.from_nullable([1_i64, nil, 3_i64, 4_i64]),
  })
end

# Two groups of two, so a window that borrows across the boundary answers
# differently from one that stays inside its group.
private def window_frame : Prism::DataFrame
  Prism.from_columns({
    k: Arrow::StringArray.from_values(["a", "a", "b", "b"]),
    v: Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64]),
  })
end

private def null_key_batch : Arrow::RecordBatch
  Arrow::RecordBatch.from_columns({
    region: Arrow::StringArray.from_nullable(["east", nil, "east"]),
    price:  Arrow::Float64Array.from_values([1.0, 2.0, 3.0]),
  })
end

private def null_key_frame : Prism::DataFrame
  Prism.from_arrow(null_key_batch)
end

# Counts evaluations, to prove a grouped aggregate reduces one operand across
# every group instead of re-evaluating the expression per group.
private class CountedOperand < Prism::Expr
  @@evals = 0

  def self.evals : Int32
    @@evals
  end

  def self.reset : Nil
    @@evals = 0
  end

  getter inner : Prism::Expr

  def initialize(@inner : Prism::Expr)
  end

  def key : String
    "counted(#{@inner.key})"
  end

  def columns : Array(String)
    @inner.columns
  end

  def dtype(schema : Arrow::Schema) : Arrow::DataType
    @inner.dtype(schema)
  end

  def eval(ctx : Prism::EvalContext) : Prism::Datum
    @@evals += 1
    @inner.eval(ctx)
  end
end

describe Prism::GroupBy do
  describe "single key" do
    it "returns groups in discovery order by default" do
      grouped = group_frame.group_by("region").aggregate(
        total: col("price").sum,
      )

      grouped["region"].to_a.should eq(["west", "east"])
      grouped["total"].to_a.should eq([90.0, 20.0])
    end

    it "sorts by key when maintain_order is false" do
      grouped = group_frame.group_by("region", maintain_order: false).aggregate(
        total: col("price").sum,
      )

      grouped["region"].to_a.should eq(["east", "west"])
      grouped["total"].to_a.should eq([20.0, 90.0])
    end

    it "counts non-null values and all rows separately" do
      grouped = group_frame.group_by("region").aggregate(
        present: col("price").count,
        rows: col("price").count_all,
      )

      grouped["present"].to_a.should eq([3_u32, 1_u32])
      grouped["rows"].to_a.should eq([3_u32, 2_u32])
    end

    it "computes mean, min, max, first and last" do
      grouped = group_frame.group_by("region").aggregate(
        mean: col("price").mean,
        low: col("price").min,
        high: col("price").max,
        first: col("price").first,
        last: col("price").last,
      )

      # west = rows 0,2,4 (10,30,50); east = rows 1,3 (20,nil)
      grouped["mean"].to_a.should eq([30.0, 20.0])
      grouped["low"].to_a.should eq([10.0, 20.0])
      grouped["high"].to_a.should eq([50.0, 20.0])
      grouped["first"].to_a.should eq([10.0, 20.0])
      grouped["last"].to_a.should eq([50.0, nil])
    end

    it "computes n_unique, median, variance and standard deviation" do
      grouped = group_frame.group_by("region").aggregate(
        distinct: col("price").n_unique,
        median: col("price").median,
        var: col("price").variance,
        sd: col("price").std,
      )

      # west = 10,30,50 -> median 30, sample variance 400, sd 20
      # east = 20,null -> two distinct values, because null counts as one
      grouped["distinct"].to_a.should eq([3_u32, 2_u32])
      grouped["median"].to_a.should eq([30.0, 20.0])
      grouped["var"].to_a.should eq([400.0, nil])
      grouped["sd"].to_a.should eq([20.0, nil])
    end
  end

  describe "multiple keys" do
    it "groups by the key combination" do
      grouped = group_frame.group_by("region", "category").aggregate(
        total: col("price").sum,
        rows: col("qty").count_all,
      )

      grouped["region"].to_a.should eq(["west", "east", "west", "east"])
      grouped["category"].to_a.should eq(["a", "a", "b", "b"])
      grouped["total"].to_a.should eq([60.0, 20.0, 30.0, nil])
      grouped["rows"].to_a.should eq([2_u32, 1_u32, 1_u32, 1_u32])
    end

    # Three keys, so the sort has to be lexicographic: `east` before `west`,
    # then `a` before `b`, then the tier. Every group here is a single row plus
    # one that is not, which is what makes a wrong key order visible.
    it "orders group keys lexicographically across three keys" do
      frame = Prism.from_columns({
        "region"   => Arrow::StringArray.from_values(["west", "east", "west", "east", "west"]),
        "category" => Arrow::StringArray.from_values(["a", "a", "b", "b", "a"]),
        "tier"     => Arrow::Int64Array.from_values([2_i64, 1_i64, 1_i64, 2_i64, 1_i64]),
        "price"    => Arrow::Float64Array.from_values([10.0, 20.0, 30.0, 40.0, 50.0]),
        "qty"      => Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64]),
      })

      grouped = frame.group_by("region", "category", "tier", maintain_order: false)
        .aggregate(total: col("price").sum, rows: col("qty").count_all)

      grouped["region"].to_a.should eq(["east", "east", "west", "west", "west"])
      grouped["category"].to_a.should eq(["a", "b", "a", "a", "b"])
      grouped["tier"].to_a.should eq([1_i64, 2_i64, 1_i64, 2_i64, 1_i64])
      grouped["total"].to_a.should eq([20.0, 40.0, 50.0, 10.0, 30.0])
      grouped["rows"].to_a.should eq([1_u32, 1_u32, 1_u32, 1_u32, 1_u32])
    end

    # A struct key is comparable but not sortable on its own, so this keeps the
    # comparator path in `Prism::SortEngine` honest: grouping by it next to a
    # scalar key must not raise "Sort not supported".
    it "groups by a struct key next to a scalar key" do
      structs = Arrow::StructArray.from_pairs([
        {Arrow::Field.new("x", Arrow::DataType.int64, true),
         Arrow::Int64Array.from_values([2_i64, 1_i64, 2_i64, 1_i64]).as(Arrow::ArrayBase)},
      ])
      frame = Prism.from_columns({
        "s"   => structs.as(Arrow::ArrayBase),
        "grp" => Arrow::StringArray.from_values(["a", "a", "b", "b"]),
        "qty" => Arrow::Int64Array.from_values([3_i64, 4_i64, 1_i64, 2_i64]),
      })

      grouped = frame.group_by(col("s"), "grp").aggregate(total: col("qty").sum)

      grouped["grp"].to_a.should eq(["a", "a", "b", "b"])
      grouped["total"].to_a.should eq([3_i64, 4_i64, 1_i64, 2_i64])
    end
  end

  describe "unsortable keys" do
    # A struct key is a legal grouping key — `distinct` already handles it through
    # the row encoding — but the key sort has to compare structs directly, which
    # only `make_comparator` can do (Phase 23).
    it "groups by a single struct key" do
      structs = Arrow::StructArray.from_pairs([
        {Arrow::Field.new("x", Arrow::DataType.int64, true),
         Arrow::Int64Array.from_values([2_i64, 1_i64, 2_i64, 1_i64, 2_i64]).as(Arrow::ArrayBase)},
      ])
      frame = Prism.from_columns({
        "s"   => structs.as(Arrow::ArrayBase),
        "qty" => Arrow::Int64Array.from_values([3_i64, 4_i64, 1_i64, 2_i64, 5_i64]),
      })

      grouped = frame.group_by(col("s"), maintain_order: false).aggregate(
        total: col("qty").sum,
        rows: col("qty").count_all,
      )

      # x=1 is one group (4 + 2), x=2 another (3 + 1 + 5).
      grouped["total"].to_a.should eq([6_i64, 9_i64])
      grouped["rows"].to_a.should eq([2_u32, 3_u32])
      # The same key set `distinct` sees, so the two keyed verbs agree.
      grouped.row_count.should eq(frame.select(col("s")).distinct.row_count)
    end

    # A decimal key is a `PrimitiveArray(Int128)` with a decimal data type, so it
    # is unsortable per column for the same reason and takes the same path.
    it "groups by a single decimal key" do
      amounts = Arrow::PrimitiveArray(Int128)
        .from_nullable([250_i128, 125_i128, nil, 125_i128])
        .with_data_type(Arrow::DataType.decimal128(10, 2))
      frame = Prism.from_columns({
        "amount" => amounts.as(Arrow::ArrayBase),
        "qty"    => Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64]),
      })

      grouped = frame.group_by(col("amount"), maintain_order: false).aggregate(
        total: col("qty").sum,
      )

      # Nulls first under `maintain_order: false`, then 1.25 (rows 2 and 4), 2.50.
      grouped["amount"].to_a.should eq([nil, 1.25, 2.5])
      grouped["total"].to_a.should eq([3_i64, 6_i64, 1_i64])
    end
  end

  describe "output names" do
    # Same failure mode as `rename`/`select`: two columns of one name, where
    # `df[name]` silently returns the first and nothing else complains.
    it "rejects the same key twice" do
      expect_raises(Prism::DuplicateColumn, /"region"/) do
        group_frame.group_by("region", "region")
      end
    end

    it "rejects an aggregate that reuses a key name" do
      expect_raises(Prism::DuplicateColumn, /grouping key/) do
        group_frame.group_by("region").aggregate(region: col("price").sum)
      end
    end

    it "still allows distinct aggregate names" do
      grouped = group_frame.group_by("region").aggregate(
        total: col("price").sum,
        rows: col("qty").count_all,
      )

      grouped.column_names.should eq(["region", "total", "rows"])
    end
  end

  describe "null keys" do
    it "keeps null keys as one group, in discovery order by default" do
      grouped = null_key_frame.group_by("region").aggregate(
        total: col("price").sum,
      )

      grouped["region"].to_a.should eq(["east", nil])
      grouped["total"].to_a.should eq([4.0, 2.0])
    end

    it "sorts null keys first when maintain_order is false" do
      grouped = null_key_frame.group_by("region", maintain_order: false).aggregate(
        total: col("price").sum,
      )

      grouped["region"].to_a.should eq([nil, "east"])
      grouped["total"].to_a.should eq([2.0, 4.0])
    end

    it "pulls null keys to the end when asked" do
      grouped = null_key_frame.group_by("region", null_keys: :last).aggregate(
        total: col("price").sum,
      )

      grouped["region"].to_a.should eq(["east", nil])
    end

    it "drops null-key rows when asked" do
      grouped = null_key_frame.group_by("region", null_keys: :drop).aggregate(
        total: col("price").sum,
      )

      grouped["region"].to_a.should eq(["east"])
      grouped["total"].to_a.should eq([4.0])
    end

    it "rejects an unknown null policy" do
      expect_raises(ArgumentError) do
        null_key_frame.group_by("region", null_keys: :sideways)
      end
    end
  end

  describe "float keys" do
    it "groups signed zero and every NaN together, agreeing with distinct" do
      signaling_nan = 0x7FF0_0000_0000_0001_u64.unsafe_as(Float64)
      frame = Prism.from_columns({
        f: Arrow::Float64Array.from_values(
          [0.0, -0.0, Float64::NAN, signaling_nan, 1.0]
        ),
        v: Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64]),
      })

      grouped = frame.group_by("f").aggregate(total: col("v").sum)

      # {0.0, NaN, 1.0}: -0.0 joins 0.0 and both NaNs are one key.
      grouped.row_count.should eq(3)
      frame.distinct("f").row_count.should eq(3)
      grouped["total"].to_a.should eq([3_i64, 7_i64, 5_i64])
    end

    it "groups dictionary-encoded floats by value, like plain float keys" do
      # Grouping encodes the *values*, so a dictionary column canonicalizes the
      # same way a plain float column does: one key for `±0.0`, one for NaN.
      dict = Arrow::DictionaryArray(Int32).new(
        Arrow::PrimitiveArray(Int32).from_values([0, 1, 2, 3]),
        Arrow::Float64Array.from_values([0.0, -0.0, Float64::NAN, Float64::NAN]),
      ).as(Arrow::ArrayBase)
      frame = Prism.from_columns({
        f: dict,
        v: Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64]),
      })

      grouped = frame.group_by("f").aggregate(total: col("v").sum)

      grouped.row_count.should eq(2)
      frame.distinct("f").row_count.should eq(2)
      grouped["total"].to_a.should eq([3_i64, 7_i64])
    end
  end

  describe "result shape" do
    it "puts key columns first, then aggregates, with derived dtypes" do
      grouped = group_frame.group_by("region").aggregate(
        total: col("price").sum,
        mean: col("price").mean,
        rows: col("qty").count,
      )

      grouped.column_names.should eq(["region", "total", "mean", "rows"])
      grouped.dtypes["region"].should eq(Arrow::DataType.utf8)
      grouped.dtypes["total"].should eq(Arrow::DataType.float64)
      grouped.dtypes["mean"].should eq(Arrow::DataType.float64)
      grouped.dtypes["rows"].should eq(Arrow::DataType.uint32)
    end

    it "returns one chunk" do
      grouped = Prism.from_batches(
        [group_batch.slice(0, 3), group_batch.slice(3, 2)]
      ).group_by("region").aggregate(total: col("price").sum)

      count = 0
      grouped.each_batch { count += 1 }
      count.should eq(1)
    end

    it "handles an empty frame with the right schema" do
      empty = group_frame.filter(col("qty") > lit(100))
      grouped = empty.group_by("region").aggregate(total: col("price").sum)

      grouped.row_count.should eq(0)
      grouped.column_names.should eq(["region", "total"])
      grouped.dtypes["total"].should eq(Arrow::DataType.float64)
    end

    it "returns null for a group whose aggregate input is entirely null" do
      batch = Arrow::RecordBatch.from_columns({
        region: Arrow::StringArray.from_values(["east", "east"]),
        price:  Arrow::Float64Array.from_nullable([nil, nil]),
      })
      grouped = Prism.from_arrow(batch).group_by("region").aggregate(
        total: col("price").sum,
        mean: col("price").mean,
      )

      grouped["total"].to_a.should eq([nil])
      grouped["mean"].to_a.should eq([nil])
    end
  end

  describe "aggregate forms" do
    it "accepts aliased aggregations through #agg" do
      grouped = group_frame.group_by("region").agg(
        col("price").sum.alias("total"),
        col("qty").max.alias("most"),
      )

      grouped.column_names.should eq(["region", "total", "most"])
      grouped["total"].to_a.should eq([90.0, 20.0])
      grouped["most"].to_a.should eq([5_i64, 4_i64])
    end

    it "accepts a Hash for runtime-built column names" do
      columns = {"total" => col("price").sum.as(Prism::Expr)}
      grouped = group_frame.group_by("region").aggregate(columns)

      grouped["total"].to_a.should eq([90.0, 20.0])
    end

    it "rejects a non-aggregate expression" do
      expect_raises(Prism::InvalidAggregation) do
        group_frame.group_by("region").aggregate(total: col("price"))
      end
    end

    it "requires an alias in the variadic form" do
      expect_raises(Prism::MissingAlias) do
        group_frame.group_by("region").agg(col("price").sum)
      end
    end
  end

  describe "one-call aggregates" do
    it "sums the named columns, keeping their names" do
      grouped = group_frame.group_by("region").sum("price", "qty")

      grouped.column_names.should eq(["region", "price", "qty"])
      grouped["price"].to_a.should eq([90.0, 20.0])
      grouped["qty"].to_a.should eq([9_i64, 6_i64])
    end

    it "defaults to every eligible column and never aggregates a key" do
      grouped = group_frame.group_by("region").sum

      # `category` is a string, so sum skips it; `region` is the key.
      grouped.column_names.should eq(["region", "price", "qty"])
      grouped["qty"].to_a.should eq([9_i64, 6_i64])
    end

    it "computes mean, median, std and var" do
      frame = group_frame.group_by("region")

      frame.mean("price")["price"].to_a.should eq([30.0, 20.0])
      frame.median("qty")["qty"].to_a.should eq([3.0, 3.0])
      frame.std("price")["price"].to_a.should eq([20.0, nil])
      frame.var("price")["price"].to_a.should eq([400.0, nil])
    end

    it "takes min and max over comparable columns" do
      grouped = group_frame.group_by("region").min

      grouped.column_names.should eq(["region", "category", "price", "qty"])
      grouped["category"].to_a.should eq(["a", "a"])
      grouped["price"].to_a.should eq([10.0, 20.0])
    end

    it "counts rows per group when no column is named" do
      grouped = group_frame.group_by("region").count

      grouped.column_names.should eq(["region", "count"])
      grouped["count"].to_a.should eq([3_u32, 2_u32])
    end

    it "counts non-null values when columns are named" do
      group_frame.group_by("region").count("price")["price"].to_a
        .should eq([3_u32, 1_u32])
    end

    it "counts distinct values with null as one, for every column by default" do
      grouped = group_frame.group_by("region").n_unique

      grouped.column_names.should eq(["region", "category", "price", "qty"])
      # east holds price 20.0 and one null, which is a value of its own.
      grouped["price"].to_a.should eq([3_u32, 2_u32])
    end

    it "matches the equivalent aggregate call" do
      one_call = group_frame.group_by("region", "category").std("price")
      explicit = group_frame.group_by("region", "category")
        .aggregate(price: col("price").std)

      one_call["price"].to_a.should eq(explicit["price"].to_a)
    end

    it "rejects a grouping key as an aggregate column" do
      expect_raises(Prism::DuplicateColumn, /grouping key/) do
        group_frame.group_by("region").sum("region")
      end
    end

    it "rejects an unknown column" do
      expect_raises(Prism::ColumnNotFound) do
        group_frame.group_by("region").sum("nope")
      end
    end

    it "raises when no column supports the aggregate" do
      frame = Prism.from_columns({
        k: Arrow::StringArray.from_values(["a"]),
        v: Arrow::StringArray.from_values(["x"]),
      })

      expect_raises(Prism::DtypeError, /sum/) { frame.group_by("k").sum }
    end
  end

  describe "vectorized aggregation" do
    # Counts evaluations, to prove the operand is reduced once for all groups.
    it "evaluates an aggregate operand once, sharing it between aggregates" do
      frame = Prism.from_columns({
        k: Arrow::Int64Array.from_values(Array.new(40) { |row| (row % 2).to_i64 }),
        v: Arrow::Int64Array.from_values(Array.new(40, &.to_i64)),
      })
      operand = CountedOperand.new(col("v"))

      CountedOperand.reset
      grouped = frame.group_by("k").aggregate(total: operand.sum, present: operand.count)

      # Two groups, but the operand is evaluated once for both.
      CountedOperand.evals.should eq(1)
      grouped["total"].to_a.should eq([380_i64, 400_i64])
      grouped["present"].to_a.should eq([20_u32, 20_u32])
    end

    it "sums narrow integers in the column dtype, wrapping like Arrow" do
      column = Arrow::PrimitiveArray(Int16)
        .from_values([30_000_i16, 30_000_i16, 30_000_i16, 7_i16])
      frame = Prism.from_columns({
        k: Arrow::StringArray.from_values(["a", "a", "a", "b"]),
        v: column,
      })

      grouped = frame.group_by("k").aggregate(total: col("v").sum)

      grouped.dtypes["total"].should eq(Arrow::DataType.int16)
      # 30_000 + 30_000 + 30_000 overflows Int16; the kernel wraps, and so must
      # the grouped fold.
      wrapped = Arrow.sum(column.slice(0, 3).as(Arrow::PrimitiveArray(Int16)))
      grouped["total"].to_a.map(&.as(Int16?)).should eq([wrapped, 7_i16])
    end

    it "takes float extremes in IEEE total order, like Arrow" do
      values = [0.0, -0.0, -1.5, Float64::NAN, 3.0]
      frame = Prism.from_columns({
        k: Arrow::StringArray.from_values(["a", "a", "a", "b", "b"]),
        v: Arrow::Float64Array.from_values(values),
      })

      grouped = frame.group_by("k").aggregate(low: col("v").min, high: col("v").max)

      # -0.0 sorts below 0.0, and NaN sorts above +inf, so it is never the min.
      grouped["low"].to_a.should eq([-1.5, 3.0])
      grouped["high"].to_a[0].as(Float64).should eq(0.0)
      grouped["high"].to_a[1].as(Float64).nan?.should be_true
    end

    it "keeps a null at the group edge for first and last" do
      batch = Arrow::RecordBatch.from_columns({
        k: Arrow::StringArray.from_values(["a", "a", "a"]),
        v: Arrow::Float64Array.from_nullable([nil, 2.0, nil]),
      })

      grouped = Prism.from_arrow(batch).group_by("k").aggregate(
        first: col("v").first,
        last: col("v").last,
      )

      grouped["first"].to_a.should eq([nil])
      grouped["last"].to_a.should eq([nil])
    end

    it "counts zero for a group whose values are all null" do
      frame = Prism.from_columns({
        k: Arrow::StringArray.from_values(["a", "a", "b"]),
        v: Arrow::Int64Array.from_nullable([nil, nil, 5_i64]),
      })

      grouped = frame.group_by("k").aggregate(
        present: col("v").count,
        rows: col("v").count_all,
        total: col("v").sum,
      )

      grouped["present"].to_a.should eq([0_u32, 1_u32])
      grouped["rows"].to_a.should eq([2_u32, 1_u32])
      grouped["total"].to_a.should eq([nil, 5_i64])
    end

    it "takes boolean extremes like Arrow's bool_and/bool_or" do
      frame = Prism.from_columns({
        k:    Arrow::StringArray.from_values(["a", "a", "b", "b", "c"]),
        flag: Arrow::BooleanArray.from_nullable([true, false, true, true, nil]),
      })

      grouped = frame.group_by("k").aggregate(low: col("flag").min, high: col("flag").max)

      grouped["low"].to_a.should eq([false, true, nil])
      grouped["high"].to_a.should eq([true, true, nil])
    end
  end

  describe "expression keys" do
    it "groups by an aliased expression" do
      grouped = group_frame.group_by(
        (col("qty") % lit(2)).cast(Arrow::DataType.int64).alias("parity"),
      ).aggregate(rows: col("qty").count_all)

      grouped.column_names.should eq(["parity", "rows"])
      grouped.row_count.should eq(2)
    end

    # A key is evaluated once over the consolidated frame, so a window in it is
    # the column's however the frame arrived.
    it "groups by a windowed key across chunks" do
      batch = Arrow::RecordBatch.from_columns({
        v: Arrow::Int64Array.from_values([5_i64, 1_i64, 4_i64, 2_i64]),
      })
      chunked = Prism.from_batches([batch.slice(0, 2), batch.slice(2, 2)])

      grouped = chunked.group_by(col("v").rank.alias("r"), maintain_order: false)
        .aggregate(rows: col("v").count_all)

      grouped["r"].to_a.should eq([1_u32, 2_u32, 3_u32, 4_u32])
      grouped["rows"].to_a.should eq([1_u32, 1_u32, 1_u32, 1_u32])
    end
  end

  # A window or a strategy fill inside an aggregate answers for a row using its
  # neighbours, and in `group_by` those neighbours are the group's. The
  # vectorized tier evaluates the operand once over the whole sorted frame, which
  # would borrow across group boundaries, so these take the per-group path.
  describe "windows inside an aggregate" do
    it "shifts within the group, not across groups" do
      grouped = window_frame.group_by("k").aggregate(total: col("v").shift(1).sum)

      # Group `b` starts null (its own first row shifted), not with group `a`'s
      # last value: 30, not 50.
      grouped["total"].to_a.should eq([10_i64, 30_i64])
    end

    it "fills within the group" do
      frame = Prism.from_columns({
        k: Arrow::StringArray.from_values(["a", "a", "b", "b"]),
        v: Arrow::Int64Array.from_nullable([1_i64, nil, nil, 40_i64]),
      })

      grouped = frame.group_by("k").aggregate(
        filled: col("v").fill_null(strategy: :forward).sum,
      )

      # Group `b`'s leading null has nothing to borrow inside the group, so it
      # stays null and the group sums to 40; borrowing group `a`'s 1 would give
      # 41.
      grouped["filled"].to_a.should eq([2_i64, 40_i64])

      backward = frame.group_by("k").aggregate(
        filled: col("v").fill_null(strategy: :backward).sum,
      )
      # The mirror: group `a`'s trailing null has nothing after it inside the
      # group, so it stays null and the group sums to 1; borrowing group `b`'s 40
      # would give 41.
      backward["filled"].to_a.should eq([1_i64, 80_i64])
    end

    it "ranks within the group" do
      grouped = window_frame.group_by("k").aggregate(highest: col("v").rank.max)

      grouped["highest"].to_a.should eq([2_u32, 2_u32])
    end

    it "windows under an arithmetic operand" do
      grouped = window_frame.group_by("k").aggregate(double: (col("v") * lit(2_i64)).shift(1).sum)

      grouped["double"].to_a.should eq([20_i64, 60_i64])
    end

    it "diffs within the group" do
      grouped = window_frame.group_by("k").aggregate(change: col("v").diff.sum)

      # `a`: 20 - 10 = 10; `b`: 40 - 30 = 10.
      grouped["change"].to_a.should eq([10_i64, 10_i64])
    end

    it "agrees with the lazy plan" do
      eager = window_frame.group_by("k").aggregate(total: col("v").shift(1).sum)
      lazy = window_frame.lazy.group_by("k").aggregate(total: col("v").shift(1).sum).collect

      lazy.should eq(eager)
    end

    it "keeps a plain aggregate on the vectorized path" do
      # The per-group fallback is the slow path; an element-wise operand must not
      # take it.
      operand = CountedOperand.new(col("v"))

      CountedOperand.reset
      window_frame.group_by("k").aggregate(total: operand.sum).row_count.should eq(2)

      CountedOperand.evals.should eq(1)
    end
  end

  # Polars clones the operand's field for an aggregate and changes only its dtype,
  # so the output flag is the input column's. Prism follows that, and is precise
  # where the kernel is: a count never returns null, and the two moment aggregates
  # can (a group with `count <= ddof` has no deviation).
  describe "output nullability" do
    it "keeps a non-null key and a full aggregate non-null" do
      grouped = typed_frame.group_by("key").aggregate(total: col("full").sum)

      grouped.schema.field_with_name("key").nullable?.should be_false
      grouped.schema.field_with_name("total").nullable?.should be_false
    end

    it "keeps a nullable key nullable unless null keys are dropped" do
      frame = Prism.from_columns({
        key: Arrow::StringArray.from_nullable(["a", nil]),
        v:   Arrow::Int64Array.from_values([1_i64, 2_i64]),
      })

      frame.group_by("key").aggregate(total: col("v").sum)
        .schema.field_with_name("key").nullable?.should be_true
      frame.group_by("key", null_keys: :drop).aggregate(total: col("v").sum)
        .schema.field_with_name("key").nullable?.should be_false
    end

    it "inherits the operand's flag for the aggregates that cannot null a group" do
      grouped = typed_frame.group_by("key").aggregate(
        full_sum: col("full").sum,
        full_min: col("full").min,
        full_max: col("full").max,
        full_mean: col("full").mean,
        full_first: col("full").first,
        full_last: col("full").last,
        full_median: col("full").median,
        gaps_sum: col("gaps").sum,
        gaps_mean: col("gaps").mean,
        gaps_first: col("gaps").first,
      )

      %w[full_sum full_min full_max full_mean full_first full_last full_median].each do |name|
        grouped.schema.field_with_name(name).nullable?.should be_false, name
      end
      %w[gaps_sum gaps_mean gaps_first].each do |name|
        grouped.schema.field_with_name(name).nullable?.should be_true, name
      end
    end

    it "never calls a count null" do
      grouped = typed_frame.group_by("key").aggregate(
        present: col("gaps").count,
        rows: col("gaps").count_all,
        distinct: col("gaps").n_unique,
      )

      %w[present rows distinct].each do |name|
        grouped.schema.field_with_name(name).nullable?.should be_false, name
      end
    end

    it "keeps std and var nullable, because a group can be too small" do
      frame = Prism.from_columns({
        key: Arrow::StringArray.from_values(["a", "b"]),
        v:   Arrow::Int64Array.from_values([1_i64, 2_i64]),
      })

      grouped = frame.group_by("key").aggregate(s: col("v").std, v2: col("v").variance)

      grouped.schema.field_with_name("s").nullable?.should be_true
      grouped.schema.field_with_name("v2").nullable?.should be_true
      # One row per group with ddof 1: the claim is real, not conservative.
      grouped["s"].to_a.should eq([nil, nil])
    end

    it "applies the same rule to the one-call aggregates" do
      grouped = typed_frame.group_by("key").sum("full")

      grouped.schema.field_with_name("key").nullable?.should be_false
      grouped.schema.field_with_name("full").nullable?.should be_false
    end

    it "agrees with the plan" do
      eager = typed_frame.group_by("key").aggregate(
        total: col("full").sum,
        rows: col("gaps").count,
        spread: col("full").std,
        firsts: col("gaps").first,
      )
      lazy = typed_frame.lazy.group_by("key").aggregate(
        total: col("full").sum,
        rows: col("gaps").count,
        spread: col("full").std,
        firsts: col("gaps").first,
      )

      lazy.schema.should eq(eager.schema)
      lazy.collect.schema.should eq(eager.schema)
    end

    it "claims nothing the values contradict" do
      grouped = typed_frame.group_by("key").aggregate(
        total: col("full").sum,
        rows: col("gaps").count,
        gaps: col("gaps").sum,
        spread: col("full").std,
      )

      grouped.schema.fields.each do |field|
        next if field.nullable?

        grouped[field.name].null_count.should eq(0), field.name
      end
    end
  end
end

describe "eager group_by column pruning" do
  describe ".required_columns" do
    it "returns the keys and aggregate operands in frame order" do
      keys = [col("region").as(Prism::Expr)]
      aggregates = {"total" => col("qty").sum}

      Prism::GroupBy
        .required_columns(keys, aggregates, ["region", "price", "qty", "note"])
        .should eq(["region", "qty"])
    end

    it "includes columns read inside an aggregate expression" do
      keys = [col("region").as(Prism::Expr)]
      aggregates = {"margin" => (col("price") - col("cost")).sum}

      Prism::GroupBy
        .required_columns(keys, aggregates, ["region", "price", "cost", "qty"])
        .should eq(["region", "price", "cost"])
    end

    it "includes the columns an expression key reads" do
      keys = [(col("qty") % lit(2)).alias("parity").as(Prism::Expr)]
      aggregates = {"n" => col("qty").count}

      Prism::GroupBy
        .required_columns(keys, aggregates, ["region", "qty"])
        .should eq(["qty"])
    end

    it "ignores columns nothing reads" do
      keys = [col("region").as(Prism::Expr)]

      Prism::GroupBy
        .required_columns(keys, {"n" => col("qty").count}, ["region", "qty", "price"])
        .should eq(["region", "qty"])
    end
  end

  it "aggregates a wide frame correctly" do
    columns = {} of String => Arrow::ArrayBase
    columns["region"] = Arrow::StringArray.from_values(["east", "west", "east", "west"])
    columns["qty"] = Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64])
    40.times do |index|
      columns["payload_#{index}"] = Arrow::Int64Array.from_values(
        [index.to_i64, index.to_i64, index.to_i64, index.to_i64]
      )
    end

    frame = Prism.from_columns(columns)
    grouped = frame.group_by("region").aggregate(total: col("qty").sum)

    grouped.column_names.should eq(["region", "total"])
    grouped["region"].to_a.should eq(["east", "west"])
    grouped["total"].to_a.should eq([4_i64, 6_i64])
  end

  it "does not need a payload column to exist for the aggregate to run" do
    # `count_all` over a key reads no other column, so a frame with a single
    # column still groups; this pins the pruning set for the degenerate case.
    frame = Prism.from_columns({region: Arrow::StringArray.from_values(["east", "west"])})
    grouped = frame.group_by("region").aggregate(n: col("region").count_all)

    grouped["n"].to_a.should eq([1_u32, 1_u32])
  end
end
