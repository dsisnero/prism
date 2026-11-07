require "../spec_helper"

include Prism::DSL

private def plan_sales_path : String
  path = SpecPaths.temp("plan_matrix_sales.parquet")
  SpecFrames.sales.write_parquet(path, row_group_size: 2)
  path
end

private def plan_right_path : String
  path = SpecPaths.temp("plan_matrix_right.parquet")
  Prism.from_columns({
    region: Arrow::StringArray.from_values(["west", "east"]),
    code:   Arrow::StringArray.from_values(["W", "E"]),
  }).write_parquet(path)
  path
end

private def plan_right : Prism::DataFrame
  Prism.from_columns({
    region: Arrow::StringArray.from_values(["west", "east"]),
    code:   Arrow::StringArray.from_values(["W", "E"]),
  })
end

# One row per verb: the lazy and eager spellings of the same query. The matrix
# asserts the two agree on the schema and on the rows.
private def parity_rows : Array(Tuple(String, Prism::LazyFrame, Prism::DataFrame))
  frame = SpecFrames.sales
  right = plan_right

  [
    {"select", frame.lazy.select("region", "qty"), frame.select("region", "qty")},
    {"select expression", frame.lazy.select((col("qty") * 2).alias("double")), frame.select((col("qty") * 2).alias("double"))},
    {"filter", frame.lazy.filter(col("qty") > 2), frame.filter(col("qty") > 2)},
    {"remove", frame.lazy.remove(col("qty") > 3), frame.remove(col("qty") > 3)},
    {"with_column", frame.lazy.with_column("double", col("qty") * 2), frame.with_column("double", col("qty") * 2)},
    {"with_columns", frame.lazy.with_columns(double: col("qty") * 2, flag: col("qty") > 2), frame.with_columns(double: col("qty") * 2, flag: col("qty") > 2)},
    {"sort_by ascending", frame.lazy.sort_by("qty"), frame.sort_by("qty")},
    {"sort_by descending", frame.lazy.sort_by("qty", order: :desc), frame.sort_by("qty", order: :desc)},
    {"sort_by two keys", frame.lazy.sort_by("region", "price"), frame.sort_by("region", "price")},
    {"head", frame.lazy.head(3), frame.head(3)},
    {"tail", frame.lazy.tail(3), frame.tail(3)},
    {"slice", frame.lazy.slice(1, 2), frame.slice(1, 2)},
    {"limit", frame.lazy.limit(2), frame.slice(0, 2)},
    {"distinct", frame.lazy.distinct, frame.distinct},
    {"distinct on keys", frame.lazy.distinct("region"), frame.distinct("region")},
    {"drop", frame.lazy.drop("price"), frame.drop("price")},
    {"rename", frame.lazy.rename({"qty" => "count"}), frame.rename({"qty" => "count"})},
    {"cast", frame.lazy.cast({"qty" => Arrow::DataType.float64}), frame.cast({"qty" => Arrow::DataType.float64})},
    {"fill_null value", frame.lazy.fill_null(0), frame.fill_null(0)},
    {"fill_null by column", frame.lazy.fill_null({"price" => 0.0}), frame.fill_null({"price" => 0.0})},
    {"fill_null forward", frame.lazy.fill_null(strategy: :forward), frame.fill_null(strategy: :forward)},
    {"drop_nulls", frame.lazy.drop_nulls, frame.drop_nulls},
    {"drop_nulls on a column", frame.lazy.drop_nulls("price"), frame.drop_nulls("price")},
    {"with_row_index", frame.lazy.with_row_index, frame.with_row_index},
    {"top_n", frame.lazy.top_n(2, "qty"), frame.top_n(2, "qty")},
    {"group_by aggregate", frame.lazy.group_by("region").aggregate(total: col("qty").sum), frame.group_by("region").aggregate(total: col("qty").sum)},
    {"group_by count", frame.lazy.group_by("region").count, frame.group_by("region").count},
    {"group_by one-call sum", frame.lazy.group_by("region").sum("qty"), frame.group_by("region").sum("qty")},
    {"group_by n_unique", frame.lazy.group_by("region").n_unique("qty"), frame.group_by("region").n_unique("qty")},
    {"join", frame.lazy.join(right, on: "region"), frame.join(right, on: "region")},
    {"filter then select then sort then head",
     frame.lazy.filter(col("qty") > 1).select("qty", "price").sort_by("qty", order: :desc).head(2),
     frame.filter(col("qty") > 1).select("qty", "price").sort_by("qty", order: :desc).head(2)},
    {"with_column then filter on it",
     frame.lazy.with_column("flag", col("qty") > 2).filter(col("flag")),
     frame.with_column("flag", col("qty") > 2).filter(col("flag"))},
  ]
end

describe "lazy plan matrix" do
  it "answers the eager verb for every verb" do
    parity_rows.each do |(label, lazy, eager)|
      lazy.schema.should eq(eager.schema), "#{label} schema"
      lazy.collect.should eq(eager), "#{label} rows"
    end
  end

  it "keeps the plan's schema equal to the collected schema" do
    frame = SpecFrames.sales
    lazy = frame.lazy
      .with_column("double", col("qty") * 2)
      .filter(col("double") > 4)
      .group_by("region")
      .aggregate(total: col("double").sum)
      .sort_by("total", order: :desc)
      .head(2)

    collected = lazy.collect
    lazy.schema.fields.map(&.name).should eq(collected.column_names)
    lazy.schema.should eq(collected.schema)
  end

  it "prunes a parquet scan to the columns the query reads" do
    plan = Prism.scan_parquet(plan_sales_path)
      .filter(col("qty") > 2)
      .select("region")
      .explain

    # `qty` survives only because the predicate reads it.
    plan.should contain("projection: [region, qty]")
    plan.should_not contain("price")
    plan.should contain("predicate: gt(col:qty,lit:2)")
  end

  it "leaves a column-level predicate above the scan" do
    plan = Prism.scan_parquet(plan_sales_path)
      .filter(col("price").shift(1) > 0)
      .select("qty")
      .explain

    plan.should contain("Filter gt(shift(col:price,1),lit:0)")
    # A column-level conjunct must not reach the batch-at-a-time reader.
    plan.should_not contain("predicate:")
  end

  it "composes a limit with a slice already on the scan" do
    path = plan_sales_path

    # The scan keeps one window; a second limit narrows it instead of replacing
    # it. Replacing dropped the earlier offset and read the wrong rows.
    plan = Prism.scan_parquet(path).slice(2, 4).head(3).explain
    plan.should contain("offset: 2")
    plan.should contain("limit: 3")

    lazy = Prism.scan_parquet(path).slice(2, 4).head(3).collect
    eager = SpecFrames.sales.slice(2, 4).head(3)
    lazy["qty"].to_a.should eq(eager["qty"].to_a)
    lazy["qty"].to_a.should eq([3_i64, 4_i64, 5_i64])

    # The count is clamped to what the inner window left.
    Prism.scan_parquet(path).slice(2, 4).head(10).collect["qty"].to_a
      .should eq([3_i64, 4_i64, 5_i64])
    Prism.scan_parquet(path).slice(1, 4).slice(1, 2).collect["qty"].to_a
      .should eq([3_i64, 4_i64])
    Prism.scan_parquet(path).head(4).slice(1, 2).collect["qty"].to_a
      .should eq([2_i64, 3_i64])
  end

  it "matches the eager answer for every pair of windows" do
    frame = SpecFrames.sales
    lazy = Prism.scan_parquet(plan_sales_path)
    pairs = [
      {"slice then slice", lazy.slice(2, 4).slice(1, 2), frame.slice(2, 4).slice(1, 2)},
      {"slice then head", lazy.slice(2, 4).head(2), frame.slice(2, 4).head(2)},
      {"head then slice", lazy.head(5).slice(2, 2), frame.head(5).slice(2, 2)},
      {"head then tail", lazy.head(5).tail(2), frame.head(5).tail(2)},
      {"tail then head", lazy.tail(5).head(2), frame.tail(5).head(2)},
      {"slice then row index", lazy.slice(2, 3).with_row_index, frame.slice(2, 3).with_row_index},
      {"slice then sort", lazy.slice(2, 5).sort_by("qty", order: :desc).head(2), frame.slice(2, 5).sort_by("qty", order: :desc).head(2)},
      {"slice then group_by", lazy.slice(0, 4).group_by("region").aggregate(n: col("qty").count), frame.slice(0, 4).group_by("region").aggregate(n: col("qty").count)},
      {"slice then distinct", lazy.slice(2, 3).distinct("region"), frame.slice(2, 3).distinct("region")},
      {"filter slice head", lazy.filter(col("qty") > 2).slice(1, 3).head(2), frame.filter(col("qty") > 2).slice(1, 3).head(2)},
    ]

    pairs.each do |(label, lazy_frame, eager_frame)|
      lazy_frame.schema.should eq(eager_frame.schema), "#{label} schema"
      lazy_frame.collect.should eq(eager_frame), "#{label} rows"
    end
  end

  it "drops a dead computed column and folds constant predicates" do
    path = plan_sales_path

    dead = Prism.scan_parquet(path)
      .with_column("unused", col("qty") * 2)
      .select("qty")
      .explain
    dead.should_not contain("WithColumn")

    Prism.scan_parquet(path).filter(lit(false)).explain.should eq("Plan (optimized):\n  Empty\n")

    optimized = Prism.scan_parquet(path).filter(col("qty") > 2).select("region")
    optimized.explain.should_not contain("Filter")
    optimized.explain(optimized: false).should contain("Filter gt(col:qty,lit:2)")
    optimized.explain(optimized: false).should_not contain("predicate:")
  end
end
