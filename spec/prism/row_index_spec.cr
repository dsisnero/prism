require "../spec_helper"

include Prism::DSL

# Two batches, so a row number has to cross a chunk boundary.
private def chunked_frame : Prism::DataFrame
  frame = Prism.from_columns({"v" => Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64, 50_i64])})
  batch = frame.to_arrow
  Prism::DataFrame.new(frame.schema, [batch.slice(0, 2), batch.slice(2, 3)])
end

describe "LazyFrame#with_row_index" do
  it "numbers rows continuously across chunks, like the eager verb" do
    chunked = chunked_frame
    lazy = chunked.lazy.with_row_index

    lazy.schema.should eq(chunked.with_row_index.schema)
    lazy.collect.to_arrow.should eq(chunked.with_row_index.to_arrow)
    lazy.collect["index"].to_a.should eq([0_u32, 1_u32, 2_u32, 3_u32, 4_u32])
  end

  it "takes a name and an offset" do
    chunked = chunked_frame
    lazy = chunked.lazy.with_row_index("n", offset: 5)

    lazy.collect["n"].to_a.should eq([5_u32, 6_u32, 7_u32, 8_u32, 9_u32])
    lazy.collect.schema.should eq(chunked.with_row_index("n", offset: 5).schema)
  end

  it "declares the index first and non-null" do
    schema = chunked_frame.lazy.with_row_index.schema

    schema.fields.map(&.name).should eq(["index", "v"])
    field = schema.fields.find_field("index").not_nil!
    field.data_type.should eq(Arrow::DataType.uint32)
    field.nullable?.should be_false
  end

  it "rejects a name that already exists and a negative offset" do
    chunked = chunked_frame

    expect_raises(Prism::DuplicateColumn) { chunked.lazy.with_row_index("v") }
    expect_raises(ArgumentError, /offset/) { chunked.lazy.with_row_index(offset: -1) }
  end

  it "is not moved across by a filter" do
    # Filtering after numbering keeps the original positions; pushing the filter
    # below would renumber the surviving rows.
    chunked = chunked_frame
    lazy = chunked.lazy.with_row_index.filter(col("v") > lit(20_i64))
    eager = chunked.with_row_index.filter(col("v") > lit(20_i64))

    lazy.collect.to_arrow.should eq(eager.to_arrow)
    lazy.collect["index"].to_a.should eq([2_u32, 3_u32, 4_u32])
    lazy.explain.should contain("Filter")
    lazy.explain.should contain("WithRowIndex")
  end

  it "is not moved across by a window" do
    # A slice from an offset keeps the absolute positions; a pushed-down window
    # would renumber from zero.
    chunked = chunked_frame
    lazy = chunked.lazy.with_row_index.slice(2, 2)
    eager = chunked.with_row_index.slice(2, 2)

    lazy.collect.to_arrow.should eq(eager.to_arrow)
    lazy.collect["index"].to_a.should eq([2_u32, 3_u32])
  end

  it "prunes the scan projection to what the consumer needs" do
    chunked = chunked_frame
    lazy = chunked.lazy.with_row_index.select("index")

    lazy.collect.rows.should eq([{"index" => 0_u32}, {"index" => 1_u32}, {"index" => 2_u32}, {"index" => 3_u32}, {"index" => 4_u32}])
    lazy.explain.should contain("WithRowIndex")
  end

  it "numbers a Parquet scan the same way it numbers a frame" do
    path = SpecPaths.temp("row_index_probe.parquet")
    frame = chunked_frame
    Prism.write_parquet(path, frame, row_group_size: 2, compression: :uncompressed)

    Prism.scan_parquet(path).with_row_index.collect.to_arrow
      .should eq(frame.with_row_index.to_arrow)

    # Pruning still reaches the scan under a filter, and the numbers keep their
    # absolute positions.
    Prism.scan_parquet(path).with_row_index.filter(col("v") > lit(25_i64)).collect.to_arrow
      .should eq(frame.with_row_index.filter(col("v") > lit(25_i64)).to_arrow)
  end
end

describe "LazyFrame#top_n" do
  it "keeps the same rows as the eager verb, for each order and key set" do
    frame = chunked_frame

    {
      {2, "v", :desc, :last},
      {2, "v", :asc, :last},
      {3, "v", :desc, :first},
    }.each do |(count, key, order, nulls)|
      lazy = frame.lazy.top_n(count, key, order: order, nulls: nulls)
      eager = frame.top_n(count, key, order: order, nulls: nulls)

      lazy.schema.should eq(eager.schema)
      lazy.collect.to_arrow.should eq(eager.to_arrow)
    end
  end

  it "fuses the sort and the window, so only the prefix is ordered" do
    lazy = chunked_frame.lazy.top_n(2, "v")

    lazy.explain.should contain("slice: offset=0 count=2")
    lazy.explain.should_not contain("Limit")
  end

  it "validates the count" do
    expect_raises(ArgumentError, /count/) { chunked_frame.lazy.top_n(-1, "v") }
  end
end
