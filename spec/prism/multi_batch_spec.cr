require "../spec_helper"

include Prism::DSL

# The same six rows in three batches and in one, with a null in the key column.
private def multi_batch_frames : Tuple(Prism::DataFrame, Prism::DataFrame)
  frame = Prism.from_columns({
    "k" => Arrow::StringArray.from_nullable(["a", "b", nil, "a", "b", "b"]),
    "n" => Arrow::Int64Array.from_nullable([1_i64, 2_i64, 3_i64, 4_i64, nil, 2_i64]),
    "v" => Arrow::Float64Array.from_values([10.0, 20.0, 30.0, 40.0, 50.0, 60.0]),
  })
  batch = frame.to_arrow
  chunked = Prism::DataFrame.new(
    frame.schema,
    [batch.slice(0, 2), batch.slice(2, 2), batch.slice(4, 2)],
  )
  {chunked, frame}
end

private def batch_count(frame : Prism::DataFrame) : Int32
  count = 0
  frame.each_batch { |_| count += 1 }
  count
end

# The Phase 40 invariant, applied to the row-reshaping verbs: the same rows in
# two batches must answer like one batch. Every row-reshaping verb consolidates
# through `#to_arrow`, so the values cannot depend on where a chunk boundary
# falls; the chunk-shaped verbs (filter, drop_nulls, select, …) answer per
# batch.
describe "row-reshaping verbs on a multi-batch frame" do
  it "answers the same rows as the single-batch frame" do
    chunked, whole = multi_batch_frames
    right = Prism.from_columns({"k" => Arrow::StringArray.from_nullable(["a", "b"])})

    cases = {
      "distinct"         => ->(f : Prism::DataFrame) { f.distinct },
      "distinct(k)"      => ->(f : Prism::DataFrame) { f.distinct("k") },
      "drop_nulls"       => ->(f : Prism::DataFrame) { f.drop_nulls },
      "drop_nulls(k)"    => ->(f : Prism::DataFrame) { f.drop_nulls("k") },
      "sort_by(k)"       => ->(f : Prism::DataFrame) { f.sort_by("k") },
      "sort_by two keys" => ->(f : Prism::DataFrame) { f.sort_by(col("k").desc, col("n").asc) },
      "sort_by nulls"    => ->(f : Prism::DataFrame) { f.sort_by("k", nulls: :first) },
      "top_n(2, v)"      => ->(f : Prism::DataFrame) { f.top_n(2, "v") },
      "group_by(k)"      => ->(f : Prism::DataFrame) { f.group_by("k").aggregate(s: col("v").sum) },
      "group_by drop"    => ->(f : Prism::DataFrame) { f.group_by("k", null_keys: :drop).aggregate(c: col("v").count) },
      "group_by ordered" => ->(f : Prism::DataFrame) { f.group_by("k", maintain_order: false).aggregate(c: col("v").count) },
      "join(k)"          => ->(f : Prism::DataFrame) { f.join(right, on: "k") },
      "join semi"        => ->(f : Prism::DataFrame) { f.join(right, on: "k", how: :semi) },
      "join anti"        => ->(f : Prism::DataFrame) { f.join(right, on: "k", how: :anti) },
    }

    cases.each do |label, op|
      op.call(chunked).to_arrow.should eq(op.call(whole).to_arrow), label
    end
  end

  it "keeps the element-wise verbs chunk-shaped and collapses the global ones" do
    chunked, _ = multi_batch_frames

    batch_count(chunked.drop_nulls("k")).should eq(3)
    batch_count(chunked.distinct("k")).should eq(1)
    batch_count(chunked.sort_by("k")).should eq(1)
    batch_count(chunked.group_by("k").aggregate(c: col("v").count)).should eq(1)
  end

  it "takes the same rows as the single-batch frame from a frame with no batches" do
    chunked, _ = multi_batch_frames
    empty = chunked.slice(10, 0)

    empty.distinct.row_count.should eq(0)
    empty.sort_by("k").row_count.should eq(0)
    empty.group_by("k").aggregate(c: col("v").count).row_count.should eq(0)
  end
end
