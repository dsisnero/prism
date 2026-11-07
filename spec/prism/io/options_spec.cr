require "../../spec_helper"

include Prism::DSL

private def option_frame : Prism::DataFrame
  Prism.from_columns({
    "id"   => Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64]),
    "name" => Arrow::StringArray.from_nullable(["a,b", "c;d", nil, "e\"f", "g"]),
  })
end

private def batch_sizes(frame : Prism::DataFrame) : Array(Int32)
  sizes = [] of Int32
  frame.each_batch { |batch| sizes << batch.num_rows }
  sizes
end

describe "CSV options" do
  it "round-trips through the writer and the reader" do
    frame = option_frame
    io = IO::Memory.new
    Prism.write_csv(io, frame)
    io.rewind

    Prism.read_csv(io, schema: frame.schema).to_arrow.should eq(frame.to_arrow)
  end

  it "writes the header for a frame with no batches" do
    # A header-only file reads as a frame with no batches; writing it back used
    # to produce an empty file, losing the header and every column.
    frame = Prism.read_csv(IO::Memory.new("a,b\n"))
    batch_sizes(frame).should be_empty

    io = IO::Memory.new
    Prism.write_csv(io, frame)

    io.to_s.should eq("a,b\n")
    Prism.read_csv(IO::Memory.new(io.to_s)).column_names.should eq(["a", "b"])
  end

  it "strips a UTF-8 byte-order mark, so the first column is reachable by name" do
    frame = Prism.read_csv(IO::Memory.new("\xEF\xBB\xBFa,b\n1,2\n"))

    frame.column_names.should eq(["a", "b"])
    frame["a"].to_a.should eq([1_i64])
  end

  it "takes header: false, naming the columns positionally" do
    io = IO::Memory.new
    Prism.write_csv(io, option_frame, header: false)
    raw = io.to_s
    raw.lines.first.should eq("1,\"a,b\"")

    frame = Prism.read_csv(IO::Memory.new(raw), header: false)
    frame.column_names.should eq(["column_1", "column_2"])
    frame.row_count.should eq(5)
  end

  it "takes a delimiter and still honours quoting" do
    frame = Prism.read_csv(IO::Memory.new("id;name\n1;\"a,b\"\n2;c\n"), delimiter: ';')

    frame.column_names.should eq(["id", "name"])
    frame.rows.should eq([
      {"id" => 1_i64, "name" => "a,b"},
      {"id" => 2_i64, "name" => "c"},
    ])
  end

  it "infers from the infer_rows window, falling back to string for a mixed column" do
    # Row three's `abc` is inside the window, so the column is string.
    wide = Prism.read_csv(IO::Memory.new("a,b\n1,2\n3,4\nabc,6\n"), infer_rows: 3)
    wide.dtypes["a"].should eq(Arrow::DataType.utf8)
    wide.dtypes["b"].should eq(Arrow::DataType.int64)

    # A one-row window infers Int64, and the later value then fails to parse
    # rather than becoming null.
    expect_raises(Arrow::ArrowError, /abc|Int64/) do
      Prism.read_csv(IO::Memory.new("a,b\n1,2\n3,4\nabc,6\n"), infer_rows: 1)
    end

    # `infer_rows: 0` reads every column as text.
    strings = Prism.read_csv(IO::Memory.new("a,b\n1,2\n"), infer_rows: 0)
    strings.dtypes.values.uniq.should eq([Arrow::DataType.utf8])
  end

  it "chunks by batch_size and reads the same rows" do
    io = IO::Memory.new
    Prism.write_csv(io, option_frame)
    io.rewind

    chunked = Prism.read_csv(io, batch_size: 2)
    batch_sizes(chunked).should eq([2, 2, 1])
    chunked.row_count.should eq(5)
  end

  it "reads quoted newlines and CRLF line endings" do
    quoted = Prism.read_csv(IO::Memory.new("a,b\n\"x\ny\",1\n\"q\",2\n"))
    quoted["a"].to_a.should eq(["x\ny", "q"])

    crlf = Prism.read_csv(IO::Memory.new("a,b\r\n1,2\r\n3,4\r\n"))
    crlf.rows.should eq([{"a" => 1_i64, "b" => 2_i64}, {"a" => 3_i64, "b" => 4_i64}])
  end

  it "reads an empty string back as null, the one CSV loss it cannot avoid" do
    # An empty cell is the CSV spelling of null, so a real empty string is not
    # distinguishable on the way back (Polars behaves the same). Pinned so a
    # future change to the null rule is a deliberate one.
    frame = Prism.from_columns({"s" => Arrow::StringArray.from_nullable(["", nil, "x"])})
    io = IO::Memory.new
    Prism.write_csv(io, frame)
    io.rewind

    Prism.read_csv(io, schema: frame.schema)["s"].to_a.should eq([nil, nil, "x"])
  end

  it "rejects a non-positive batch_size instead of reading nothing" do
    expect_raises(ArgumentError, /batch_size/) do
      Prism.read_csv(IO::Memory.new("a\n1\n"), batch_size: 0)
    end
    expect_raises(ArgumentError, /batch_size/) do
      Prism.read_csv(IO::Memory.new("a\n1\n"), batch_size: -1)
    end
  end
end

describe "Parquet options" do
  it "round-trips every compression it offers" do
    frame = option_frame
    path = SpecPaths.temp("options.parquet")

    %i[uncompressed snappy gzip brotli zstd lz4 lz4_raw].each do |compression|
      Prism.write_parquet(path, frame, compression: compression)
      Prism.read_parquet(path).to_arrow.should eq(frame.to_arrow), compression.to_s
    end

    Prism.write_parquet(path, frame, compression: :gzip, compression_level: 9)
    Prism.read_parquet(path).to_arrow.should eq(frame.to_arrow)
  end

  it "writes the row groups it is asked for and reads them back in batches" do
    path = SpecPaths.temp("row_groups.parquet")
    frame = option_frame
    Prism.write_parquet(path, frame, row_group_size: 2, compression: :uncompressed)

    metadata = Parquet::File::SerializedFileReader
      .new(Parquet::File::FileChunkReader.new(path)).metadata
    metadata.num_row_groups.should eq(3)

    read = Prism.read_parquet(path, batch_size: 2)
    batch_sizes(read).should eq([2, 2, 1])
    read.to_arrow.should eq(frame.to_arrow)
  end

  it "writes without statistics and still reads the values" do
    path = SpecPaths.temp("no_stats.parquet")
    frame = option_frame
    Prism.write_parquet(path, frame, statistics: false)

    Prism.read_parquet(path).to_arrow.should eq(frame.to_arrow)
  end

  it "rejects an unknown compression and a non-positive batch_size" do
    path = SpecPaths.temp("bad.parquet")
    Prism.write_parquet(path, option_frame)

    expect_raises(ArgumentError, /unknown compression/) do
      Prism.write_parquet(path, option_frame, compression: :nope)
    end
    expect_raises(ArgumentError, /batch_size/) do
      Prism.read_parquet(path, batch_size: 0)
    end
    expect_raises(ArgumentError, /batch_size/) do
      Prism.scan_parquet(path, batch_size: 0)
    end
  end
end

describe "IPC options" do
  it "round-trips the file and the stream format" do
    frame = option_frame

    {false, true}.each do |stream|
      io = IO::Memory.new
      Prism.write_ipc(io, frame, stream: stream)
      io.rewind

      Prism.read_ipc(io, stream: stream).to_arrow.should eq(frame.to_arrow)
    end
  end

  it "keeps the schema of a frame with no batches" do
    schema = Arrow::Schema.new([
      Arrow::Field.new("a", Arrow::DataType.int64, true),
    ])
    frame = Prism::DataFrame.new(schema, [] of Arrow::RecordBatch)

    io = IO::Memory.new
    Prism.write_ipc(io, frame)
    io.rewind

    Prism.read_ipc(io).column_names.should eq(["a"])
  end
end
