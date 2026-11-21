require "../spec_helper"

include Prism::DSL

# Three chunks of two, so a verb that assumes one chunk (or forgets to align two
# series) shows up as a wrong answer rather than a lucky one.
private def series_frame : Prism::DataFrame
  batch = Arrow::RecordBatch.from_columns({
    i: Arrow::Int64Array.from_nullable([1_i64, 2_i64, nil, 4_i64, 5_i64, 6_i64]),
    f: Arrow::Float64Array.from_values([1.5, 2.5, 3.5, 4.5, 5.5, 6.5]),
    s: Arrow::StringArray.from_values(["b", "a", "d", "c", "f", "e"]),
  })

  Prism.from_batches([batch.slice(0, 2), batch.slice(2, 2), batch.slice(4, 2)])
end

# The same rows in one chunk, so a verb that combines two series can be given two
# different chunkings of the same column.
private def single_chunk_frame : Prism::DataFrame
  batch = Arrow::RecordBatch.from_columns({
    i: Arrow::Int64Array.from_nullable([1_i64, 2_i64, nil, 4_i64, 5_i64, 6_i64]),
    f: Arrow::Float64Array.from_values([1.5, 2.5, 3.5, 4.5, 5.5, 6.5]),
    s: Arrow::StringArray.from_values(["b", "a", "d", "c", "f", "e"]),
  })
  Prism.from_arrow(batch)
end

private def empty_frame : Prism::DataFrame
  series_frame.filter(col("i") > lit(100_i64))
end

describe "Series arithmetic" do
  it "adds a number to every value, keeping the dtype and the chunking" do
    series = series_frame["i"]
    summed = series + 1_i64

    summed.to_a.should eq([2_i64, 3_i64, nil, 5_i64, 6_i64, 7_i64])
    summed.dtype.should eq(Arrow::DataType.int64)
    summed.chunks.size.should eq(3)
  end

  it "adds two series of the same dtype" do
    series = series_frame["i"]

    (series + series).to_a.should eq([2_i64, 4_i64, nil, 8_i64, 10_i64, 12_i64])
  end

  it "unifies dtypes the way the expression does" do
    frame = series_frame

    mixed = frame["i"] + frame["f"]
    mixed.dtype.should eq(Arrow::DataType.float64)
    mixed.to_a.should eq([2.5, 4.5, nil, 8.5, 10.5, 12.5])
  end

  it "subtracts, multiplies, divides and takes remainders" do
    series = series_frame["i"]

    (series - 1_i64).to_a.should eq([0_i64, 1_i64, nil, 3_i64, 4_i64, 5_i64])
    (series * 2_i64).to_a.should eq([2_i64, 4_i64, nil, 8_i64, 10_i64, 12_i64])
    (series / 2_i64).to_a.should eq([0_i64, 1_i64, nil, 2_i64, 2_i64, 3_i64])
    (series % 2_i64).to_a.should eq([1_i64, 0_i64, nil, 0_i64, 1_i64, 0_i64])
  end

  it "negates" do
    series = series_frame["i"]

    (-series).to_a.should eq([-1_i64, -2_i64, nil, -4_i64, -5_i64, -6_i64])
  end

  it "propagates nulls and keeps the left name" do
    series = series_frame["i"]

    summed = series + 1_i64
    summed.name.should eq("i")
    summed.null_count.should eq(1)
  end

  it "raises on a division by zero, like the expression" do
    series = series_frame["i"]

    expect_raises(Arrow::ArrowError, /[Dd]ivide by zero|Divide/) { series / 0_i64 }
  end

  it "rejects a string column and a number" do
    series = series_frame["s"]

    expect_raises(Prism::DtypeError, /"s"/) { series + 1_i64 }
  end

  it "rejects series of different lengths" do
    frame = series_frame

    expect_raises(ArgumentError, /6 rows with 5/) do
      frame["i"] + frame["i"].head(5)
    end
  end

  it "consolidates two series whose chunking differs" do
    frame = series_frame
    other = single_chunk_frame["i"]

    frame["i"].chunks.size.should eq(3)
    other.chunks.size.should eq(1)

    summed = frame["i"] + other

    summed.to_a.should eq([2_i64, 4_i64, nil, 8_i64, 10_i64, 12_i64])
    summed.chunks.size.should eq(1)
  end

  it "answers an empty series with an empty result of the right dtype" do
    series = empty_frame["i"]

    summed = series + 1_i64
    summed.size.should eq(0)
    summed.dtype.should eq(Arrow::DataType.int64)
  end
end

describe "Series comparisons" do
  it "unifies dtypes instead of demanding identical ones" do
    frame = series_frame

    (frame["i"] > frame["f"]).to_a.should eq([false, false, nil, false, false, false])
  end

  it "still rejects a string column against a number" do
    series = series_frame["s"]

    expect_raises(Prism::DtypeError, /"s"/) { series > 1_i64 }
  end

  it "compares against a string literal" do
    (series_frame["s"] > "c").to_a.should eq([false, false, true, false, true, true])
  end
end

describe "Series#sort" do
  it "sorts the whole column ascending, nulls last, into one chunk" do
    sorted = series_frame["i"].sort

    sorted.to_a.should eq([1_i64, 2_i64, 4_i64, 5_i64, 6_i64, nil])
    sorted.chunks.size.should eq(1)
    sorted.dtype.should eq(Arrow::DataType.int64)
    sorted.name.should eq("i")
  end

  it "sorts descending" do
    series_frame["i"].sort(order: :desc).to_a
      .should eq([6_i64, 5_i64, 4_i64, 2_i64, 1_i64, nil])
  end

  it "puts nulls first when asked" do
    series_frame["i"].sort(nulls: :first).to_a
      .should eq([nil, 1_i64, 2_i64, 4_i64, 5_i64, 6_i64])
  end

  it "sorts strings" do
    series_frame["s"].sort.to_a.should eq(["a", "b", "c", "d", "e", "f"])
  end

  it "returns the series itself when there is nothing to order" do
    series = series_frame["i"].head(1)
    series.sort.same_as?(series).should be_true

    empty = empty_frame["i"]
    empty.sort.size.should eq(0)
  end
end

describe "Series#head and #tail" do
  it "takes the first rows across chunks" do
    head = series_frame["i"].head(3)

    head.to_a.should eq([1_i64, 2_i64, nil])
    head.chunks.map(&.len).should eq([2, 1])
    head.dtype.should eq(Arrow::DataType.int64)
  end

  it "takes the last rows across chunks" do
    tail = series_frame["i"].tail(3)

    tail.to_a.should eq([nil, 4_i64, 5_i64, 6_i64][1..])
    tail.chunks.map(&.len).should eq([1, 2])
  end

  it "returns itself when the count covers the series" do
    series = series_frame["i"]

    series.head(6).same_as?(series).should be_true
    series.head(60).same_as?(series).should be_true
    series.tail(6).same_as?(series).should be_true
  end

  it "returns an empty series for zero" do
    series = series_frame["i"]

    series.head(0).size.should eq(0)
    series.tail(0).size.should eq(0)
    series.head(0).dtype.should eq(Arrow::DataType.int64)
    series.head(0).to_arrow.len.should eq(0)
  end

  it "raises for a negative count, like DataFrame#head" do
    expect_raises(ArgumentError, />= 0/) { series_frame["i"].head(-1) }
    expect_raises(ArgumentError, />= 0/) { series_frame["i"].tail(-1) }
  end
end
