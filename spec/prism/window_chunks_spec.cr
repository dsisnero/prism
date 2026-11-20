require "../spec_helper"

include Prism::DSL

# Values are their own row number, so a window that reads the wrong row shows up
# as a wrong number rather than a plausible one.
private def window_batch : Arrow::RecordBatch
  Arrow::RecordBatch.from_columns({
    n: Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64]),
  })
end

private def single_chunk_frame : Prism::DataFrame
  Prism.from_arrow(window_batch)
end

# Cuts the frame into chunks of the given lengths, so a spec can put a boundary
# exactly where a window has to cross it.
private def split_frame(batch : Arrow::RecordBatch, lengths : Enumerable(Int32)) : Prism::DataFrame
  batches = [] of Arrow::RecordBatch
  offset = 0
  lengths.each do |length|
    batches << batch.slice(offset, length)
    offset += length
  end
  batches << batch.slice(offset, batch.num_rows - offset) if offset < batch.num_rows
  Prism.from_batches(batches)
end

private def chunked_frame : Prism::DataFrame
  split_frame(window_batch, {2, 2, 2})
end

private def values(frame : Prism::DataFrame, column : String = "n") : Array(Prism::Value)
  frame[column].to_a
end

describe "shift across chunk boundaries" do
  it "borrows from the previous chunk" do
    shifted = chunked_frame.with_column("prev", col("n").shift(1))

    values(shifted, "prev").should eq([nil, 1_i64, 2_i64, 3_i64, 4_i64, 5_i64])
  end

  it "borrows from as many previous chunks as the offset needs" do
    # One row per chunk: the history has to survive across two of them.
    frame = split_frame(window_batch, {1, 1, 4})

    values(frame.with_column("prev", col("n").shift(2)), "prev")
      .should eq([nil, nil, 1_i64, 2_i64, 3_i64, 4_i64])
  end

  it "borrows from the next chunk for a negative offset" do
    shifted = chunked_frame.with_column("next", col("n").shift(-1))

    values(shifted, "next").should eq([2_i64, 3_i64, 4_i64, 5_i64, 6_i64, nil])
  end

  it "borrows from as many later chunks as a negative offset needs" do
    frame = split_frame(window_batch, {1, 1, 4})

    values(frame.with_column("next", col("n").shift(-2)), "next")
      .should eq([3_i64, 4_i64, 5_i64, 6_i64, nil, nil])
  end

  it "treats every row as a boundary when each chunk holds one row" do
    frame = split_frame(window_batch, {1, 1, 1, 1, 1, 1})

    values(frame.with_column("prev", col("n").shift(1)), "prev")
      .should eq([nil, 1_i64, 2_i64, 3_i64, 4_i64, 5_i64])
    values(frame.with_column("next", col("n").shift(-1)), "next")
      .should eq([2_i64, 3_i64, 4_i64, 5_i64, 6_i64, nil])
  end

  it "leaves a shift of zero alone" do
    same = chunked_frame.with_column("same", col("n").shift(0))

    values(same, "same").should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64])
    same.schema.field_with_name("same").nullable?.should be_false
  end

  it "nulls the whole column when the offset is longer than the frame" do
    values(chunked_frame.with_column("p", col("n").shift(10)), "p")
      .should eq([nil, nil, nil, nil, nil, nil])
    values(chunked_frame.with_column("p", col("n").shift(-10)), "p")
      .should eq([nil, nil, nil, nil, nil, nil])
  end

  it "moves nulls along with the values" do
    batch = Arrow::RecordBatch.from_columns({
      n: Arrow::Int64Array.from_nullable([1_i64, nil, 3_i64, 4_i64]),
    })
    frame = split_frame(batch, {2, 2})

    values(frame.with_column("p", col("n").shift(1)), "p").should eq([nil, 1_i64, nil, 3_i64])
    values(frame.with_column("p", col("n").shift(-1)), "p").should eq([nil, 3_i64, 4_i64, nil])
  end

  it "keeps the dtype and the chunking" do
    shifted = chunked_frame.with_column("prev", col("n").shift(1))

    shifted.dtypes["prev"].should eq(Arrow::DataType.int64)
    chunks = 0
    shifted.each_batch { |_| chunks += 1 }
    chunks.should eq(3)
  end

  it "shifts a computed operand" do
    values(chunked_frame.with_column("p", (col("n") * lit(10_i64)).shift(1)), "p")
      .should eq([nil, 10_i64, 20_i64, 30_i64, 40_i64, 50_i64])
  end

  it "shifts a string column across chunks" do
    batch = Arrow::RecordBatch.from_columns({
      s: Arrow::StringArray.from_values(["a", "b", "c", "d"]),
    })
    frame = split_frame(batch, {1, 3})

    values(frame.with_column("p", col("s").shift(1)), "p").should eq([nil, "a", "b", "c"])
  end

  it "shifts the same way in a projection as in with_column" do
    projected = chunked_frame.select(col("n").shift(1).alias("prev"))

    values(projected, "prev").should eq([nil, 1_i64, 2_i64, 3_i64, 4_i64, 5_i64])
  end

  it "shifts the same way lazily" do
    lazy = chunked_frame.lazy.with_column("prev", col("n").shift(1))

    lazy.schema.should eq(chunked_frame.with_column("prev", col("n").shift(1)).schema)
    values(lazy.collect, "prev").should eq([nil, 1_i64, 2_i64, 3_i64, 4_i64, 5_i64])
  end
end

describe "diff across chunk boundaries" do
  it "diffs against the previous chunk" do
    values(chunked_frame.with_column("d", col("n").diff), "d")
      .should eq([nil, 1_i64, 1_i64, 1_i64, 1_i64, 1_i64])
  end

  it "diffs against a wider window across chunks" do
    values(chunked_frame.with_column("d", col("n").diff(2)), "d")
      .should eq([nil, nil, 2_i64, 2_i64, 2_i64, 2_i64])
  end

  it "diffs with nulls in the data" do
    batch = Arrow::RecordBatch.from_columns({
      n: Arrow::Int64Array.from_nullable([1_i64, nil, 3_i64, 4_i64]),
    })
    frame = split_frame(batch, {2, 2})

    values(frame.with_column("d", col("n").diff), "d").should eq([nil, nil, nil, 1_i64])
  end
end

# Each window keeps its own carry in the shared `EvalState`, so one window nested
# inside another — or under a fill that reads the whole column — has to stay
# correct rather than reuse the other's history.
describe "windows over windowed expressions" do
  it "shifts a shift in the opposite direction" do
    values(chunked_frame.with_column("w", col("n").shift(1).shift(-1)), "w")
      .should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, nil])
  end

  it "fills a shift backwards" do
    values(chunked_frame.with_column("w", col("n").shift(1).fill_null(strategy: :backward)), "w")
      .should eq([1_i64, 1_i64, 2_i64, 3_i64, 4_i64, 5_i64])
  end

  it "fills a diff forwards" do
    values(chunked_frame.with_column("w", col("n").diff.fill_null(strategy: :forward)), "w")
      .should eq([nil, 1_i64, 1_i64, 1_i64, 1_i64, 1_i64])
  end

  it "shifts a computed operand backwards" do
    values(chunked_frame.with_column("w", (col("n") * lit(10_i64)).shift(-1)), "w")
      .should eq([20_i64, 30_i64, 40_i64, 50_i64, 60_i64, nil])
  end
end

describe "windows in predicates" do
  # A comparison used to evaluate its operand twice (the out-of-range literal
  # fold probed it), which advanced a window's carry twice per chunk and made the
  # predicate answer for the wrong rows.
  it "filters on a shifted comparison across chunks" do
    kept = chunked_frame.filter(col("n").shift(1) > lit(2_i64))

    values(kept).should eq([4_i64, 5_i64, 6_i64])
  end

  it "filters on a diff across chunks" do
    batch = Arrow::RecordBatch.from_columns({
      n: Arrow::Int64Array.from_values([1_i64, 5_i64, 3_i64, 9_i64, 2_i64, 8_i64]),
    })
    frame = split_frame(batch, {2, 2, 2})

    kept = frame.filter(col("n").diff > lit(0_i64))

    values(kept).should eq([5_i64, 9_i64, 8_i64])
  end

  it "filters on a strategy fill across chunks" do
    batch = Arrow::RecordBatch.from_columns({
      n: Arrow::Int64Array.from_nullable([nil, 2_i64, nil, 4_i64]),
    })
    frame = split_frame(batch, {2, 2})

    # The fill crosses the boundary into chunk 2, which is what the predicate
    # then answers for.
    frame.with_column("f", col("n").fill_null(strategy: :forward))["f"].to_a
      .should eq([nil, 2_i64, 2_i64, 4_i64])

    # Rows keep their own values: row 2's `n` is still null, only the predicate
    # saw the filled one.
    kept = frame.filter(col("n").fill_null(strategy: :forward) > lit(1_i64))

    values(kept).should eq([2_i64, nil, 4_i64])
  end
end

# The reference the windows are checked against: one row at a time, over the
# whole column, with no notion of a chunk.
private def reference_shift(source : Array(Prism::Value), offset : Int32) : Array(Prism::Value)
  size = source.size
  Array(Prism::Value).new(size) do |index|
    from = index - offset
    from >= 0 && from < size ? source[from] : nil
  end
end

private def oracle_frame(values : Array(Int64?), rng : Random) : Prism::DataFrame
  batch = Arrow::RecordBatch.from_columns({n: Arrow::Int64Array.from_nullable(values)})
  size = values.size
  return Prism.from_arrow(batch) if size < 2

  cuts = [] of Int32
  remaining = size
  while remaining > 0
    take = 1 + rng.rand(Math.min(remaining, 3))
    cuts << take
    remaining -= take
  end
  split_frame(batch, cuts)
end

describe "shift matches a row-at-a-time reference" do
  it "agrees with the reference on seeded frames, whatever the chunking" do
    rng = Random.new(41)

    50.times do
      size = 1 + rng.rand(10)
      source = Array(Int64?).new(size) { rng.rand(4) == 0 ? nil : rng.rand(-20..20).to_i64 }
      frame = oracle_frame(source, rng)
      extracted = values(frame)

      (-3..3).each do |offset|
        expected = reference_shift(extracted, offset)
        values(frame.with_column("w", col("n").shift(offset)), "w")
          .should eq(expected), "shift(#{offset}) over #{size} rows in #{frame.row_count} chunks"
      end
    end
  end
end

private def rank_batch(values : Array(Int64?)) : Arrow::RecordBatch
  Arrow::RecordBatch.from_columns({n: Arrow::Int64Array.from_nullable(values)})
end

# Rank counts every value in the column, so the chunking must not show up at all:
# the single-chunk answer is the definition, and every split has to match it.
private def rank_agrees(values : Array(Int64?), cuts : Array(Int32)) : Nil
  batch = rank_batch(values)
  single = Prism.from_arrow(batch)
  chunked = split_frame(batch, cuts)

  %i[asc desc].each do |direction|
    expression = direction == :desc ? col("n").rank(descending: true) : col("n").rank

    expected = values(single.with_column("r", expression), "r")
    actual = values(chunked.with_column("r", expression), "r")
    actual.should eq(expected), "rank(#{direction}) over #{values.size} rows in #{cuts} chunks"
  end
end

describe "rank across chunk boundaries" do
  it "ranks the whole column, not each chunk" do
    # [5,1] and [4,2] would rank as [2,1] + [2,1] if the window were the chunk.
    rank_agrees([5_i64, 1_i64, 4_i64, 2_i64], [2, 2])

    chunked = split_frame(rank_batch([5_i64, 1_i64, 4_i64, 2_i64]), {2, 2})
    values(chunked.with_column("r", col("n").rank), "r").should eq([4_u32, 1_u32, 3_u32, 2_u32])
  end

  it "shares the highest rank across a boundary when values tie" do
    batch = rank_batch([5_i64, 5_i64, 1_i64, 1_i64])
    chunked = split_frame(batch, {2, 2})

    # Ties take the highest of their ranks: the 5s are 3rd and 4th, the 1s 1st
    # and 2nd.
    values(chunked.with_column("r", col("n").rank), "r").should eq([4_u32, 4_u32, 2_u32, 2_u32])
  end

  it "keeps nulls last across a boundary" do
    rank_agrees([nil, 3_i64, nil, 1_i64], [1, 3])
    rank_agrees([nil, 3_i64, nil, 1_i64], [3, 1])
  end

  it "ranks descending the same way" do
    batch = rank_batch([5_i64, 1_i64, 4_i64, 2_i64])
    chunked = split_frame(batch, {2, 2})

    values(chunked.with_column("r", col("n").rank(descending: true)), "r")
      .should eq([1_u32, 4_u32, 2_u32, 3_u32])
  end

  it "ranks strings across chunks" do
    batch = Arrow::RecordBatch.from_columns({
      s: Arrow::StringArray.from_values(["b", "d", "a", "c"]),
    })
    frame = split_frame(batch, {1, 3})

    values(frame.with_column("r", col("s").rank), "r").should eq([2_u32, 4_u32, 1_u32, 3_u32])
  end

  it "ranks the same in a projection and lazily" do
    projected = chunked_frame.select(col("n").rank.alias("r"))
    values(projected, "r").should eq([1_u32, 2_u32, 3_u32, 4_u32, 5_u32, 6_u32])

    lazy = chunked_frame.lazy.with_column("r", col("n").rank)
    lazy.schema.field_with_name("r").data_type.should eq(Arrow::DataType.uint32)
    values(lazy.collect, "r").should eq([1_u32, 2_u32, 3_u32, 4_u32, 5_u32, 6_u32])
  end

  it "ranks a zero-row chunk" do
    batch = rank_batch([3_i64, 1_i64, 2_i64])
    batches = [batch.slice(0, 1), batch.slice(1, 0), batch.slice(1, 2)]

    values(Prism.from_batches(batches).with_column("r", col("n").rank), "r")
      .should eq([3_u32, 1_u32, 2_u32])
  end

  it "agrees with the single-chunk rank on seeded frames, whatever the chunking" do
    rng = Random.new(42)

    50.times do
      size = 1 + rng.rand(10)
      source = Array(Int64?).new(size) { rng.rand(4) == 0 ? nil : rng.rand(-10..10).to_i64 }

      cuts = [] of Int32
      remaining = size
      while remaining > 0
        take = 1 + rng.rand(Math.min(remaining, 3))
        cuts << take
        remaining -= take
      end

      rank_agrees(source, cuts)
    end
  end
end
