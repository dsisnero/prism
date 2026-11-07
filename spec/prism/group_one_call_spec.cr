require "../spec_helper"

include Prism::DSL

# Two batches with a null in every column, so the one-call aggregates are asked
# the same question a chunked frame and a nullable group pose.
private def one_call_frame : Prism::DataFrame
  frame = Prism.from_columns({
    "k"    => Arrow::StringArray.from_nullable(["a", "b", "a", nil, "b", "a"]),
    "n"    => Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64]),
    "v"    => Arrow::Int64Array.from_nullable([10_i64, nil, 30_i64, 40_i64, nil, 60_i64]),
    "f"    => Arrow::Float64Array.from_nullable([1.5, 2.5, nil, 4.5, 5.5, 6.5]),
    "s"    => Arrow::StringArray.from_nullable(["x", "y", nil, "x", "z", "y"]),
    "flag" => Arrow::BooleanArray.from_nullable([true, false, nil, true, true, false]),
  })
  batch = frame.to_arrow
  Prism::DataFrame.new(
    frame.schema,
    [batch.slice(0, 2), batch.slice(2, 2), batch.slice(4, 2)],
  )
end

describe "group_by one-call aggregates" do
  it "matches the expression spelling for every aggregate" do
    frame = one_call_frame
    grouped = frame.group_by("k")

    cases = {
      "sum"        => {grouped.sum("v"), grouped.aggregate(v: col("v").sum)},
      "mean"       => {grouped.mean("v"), grouped.aggregate(v: col("v").mean)},
      "median"     => {grouped.median("v"), grouped.aggregate(v: col("v").median)},
      "std"        => {grouped.std("n"), grouped.aggregate(n: col("n").std)},
      "var"        => {grouped.var("n"), grouped.aggregate(n: col("n").variance)},
      "min"        => {grouped.min("s"), grouped.aggregate(s: col("s").min)},
      "max"        => {grouped.max("flag"), grouped.aggregate(flag: col("flag").max)},
      "n_unique"   => {grouped.n_unique("s"), grouped.aggregate(s: col("s").n_unique)},
      "count"      => {grouped.count("v"), grouped.aggregate(v: col("v").count)},
      "count rows" => {grouped.count, grouped.aggregate(count: col("k").count_all)},
      "sum all"    => {grouped.sum, grouped.aggregate(n: col("n").sum, v: col("v").sum, f: col("f").sum)},
      "min all"    => {grouped.min, grouped.aggregate(
        n: col("n").min, v: col("v").min, f: col("f").min,
        s: col("s").min, flag: col("flag").min,
      )},
      "n_unique all" => {grouped.n_unique, grouped.aggregate(
        n: col("n").n_unique, v: col("v").n_unique, f: col("f").n_unique,
        s: col("s").n_unique, flag: col("flag").n_unique,
      )},
    }

    cases.each do |label, (one_call, explicit)|
      one_call.schema.should eq(explicit.schema), "#{label}: schema"
      one_call.to_arrow.should eq(explicit.to_arrow), "#{label}: rows"
    end
  end

  it "counts rows from a key even when the key is aliased" do
    # The row-count expression used to be built from the key's *output* name, so
    # an aliased key counted a column that does not exist.
    frame = one_call_frame
    grouped = frame.group_by(col("k").alias("key")).count

    grouped.column_names.should eq(["key", "count"])
    grouped["count"].to_a.should eq([3_u32, 2_u32, 1_u32])
  end

  it "answers every lazy one-call aggregate like the eager one" do
    frame = one_call_frame
    lazy = frame.lazy

    cases = {
      "sum"          => {frame.group_by("k").sum("v"), lazy.group_by("k").sum("v")},
      "mean"         => {frame.group_by("k").mean("v"), lazy.group_by("k").mean("v")},
      "median"       => {frame.group_by("k").median("v"), lazy.group_by("k").median("v")},
      "std"          => {frame.group_by("k").std("n"), lazy.group_by("k").std("n")},
      "var"          => {frame.group_by("k").var("n"), lazy.group_by("k").var("n")},
      "min"          => {frame.group_by("k").min("s"), lazy.group_by("k").min("s")},
      "max"          => {frame.group_by("k").max("flag"), lazy.group_by("k").max("flag")},
      "n_unique"     => {frame.group_by("k").n_unique("s"), lazy.group_by("k").n_unique("s")},
      "count"        => {frame.group_by("k").count("v"), lazy.group_by("k").count("v")},
      "count rows"   => {frame.group_by("k").count, lazy.group_by("k").count},
      "sum all"      => {frame.group_by("k").sum, lazy.group_by("k").sum},
      "min all"      => {frame.group_by("k").min, lazy.group_by("k").min},
      "n_unique all" => {frame.group_by("k").n_unique, lazy.group_by("k").n_unique},
    }

    cases.each do |label, (eager, lazy_result)|
      lazy_result.schema.should eq(eager.schema), "#{label}: schema"
      lazy_result.collect.to_arrow.should eq(eager.to_arrow), "#{label}: rows"
    end
  end

  it "raises the same errors before running the plan" do
    frame = one_call_frame
    lazy = frame.lazy

    expect_raises(Prism::DuplicateColumn, /grouping key/) { lazy.group_by("k").sum("k") }
    expect_raises(Prism::ColumnNotFound, /nope/) { lazy.group_by("k").sum("nope") }

    strings = Prism.from_columns({
      k: Arrow::StringArray.from_values(["a", "b"]),
      s: Arrow::StringArray.from_values(["x", "y"]),
    })
    expect_raises(Prism::DtypeError, /no column supports/) { strings.lazy.group_by("k").sum }
  end
end
