require "../spec_helper"

include Prism::DSL

# Schema metadata is part of what a table is. A Prism frame carries an
# `Arrow::Schema`, whose root metadata holds the keys restored from the Parquet
# `ARROW:schema` payload and any other footer key/value pairs.
#
# The readers Prism follows keep it: Arrow C++ restores the embedded schema's
# metadata, Polars prefers the decoded `ARROW:schema`, and DataFusion carries it
# through single-file inference. Prism used to drop it because it built the
# frame schema from `ParquetRecordBatchReader#schema`, which upstream arrow-rs
# documents as metadata-stripped ("see the builder if the metadata is desired").
# `parquet-cr` already restores the metadata on the builder, so the read path
# only has to carry it across.
private def tagged_sales : Prism::DataFrame
  base = SpecFrames.sales
  fields = base.schema.fields.to_a
  fields[2] = fields[2].with_metadata(Arrow::Metadata.new({"unit" => "items"}))
  schema = Arrow::Schema.new(
    Arrow::Fields.from(fields),
    Arrow::Metadata.new({"owner" => "warehouse", "version" => "3"}),
  )
  batch = Arrow::RecordBatch.try_new(schema, base.batches[0].columns).not_nil!
  Prism::DataFrame.new(schema, [batch])
end

private def parquet_io(frame : Prism::DataFrame) : IO::Memory
  io = IO::Memory.new
  Prism.write_parquet(io, frame)
  io.rewind
  io
end

private def tagged_path : String
  path = SpecPaths.temp("schema_metadata.parquet")
  tagged_sales.write_parquet(path)
  path
end

describe "schema metadata" do
  it "round-trips the root and field metadata through the Parquet footer" do
    original = tagged_sales
    restored = Prism.read_parquet(parquet_io(original))

    restored.schema.metadata.should eq(original.schema.metadata)
    restored.schema.fields[2].metadata.should eq(original.schema.fields[2].metadata)
  end

  it "keeps the root metadata through a column projection" do
    read = Prism.read_parquet(parquet_io(tagged_sales), columns: ["qty", "region"])

    read.column_names.should eq(["qty", "region"])
    read.schema.metadata.should eq(Arrow::Metadata.new({"owner" => "warehouse", "version" => "3"}))
  end

  it "keeps the root metadata when a predicate read drops its helper column" do
    read = Prism.read_parquet(
      parquet_io(tagged_sales),
      columns: ["region"],
      predicate: col("qty") > lit(2_i64),
    )

    read.column_names.should eq(["region"])
    read.schema.metadata.get("owner").should eq("warehouse")
  end

  it "reports the footer metadata on a lazy plan, before and after collecting" do
    lazy = Prism.scan_parquet(tagged_path).select("region")

    lazy.schema.metadata.get("owner").should eq("warehouse")
    lazy.collect.schema.metadata.get("owner").should eq("warehouse")
  end

  it "surfaces footer key/value pairs and consumes ARROW:schema" do
    schema = SpecFrames.sales.schema
    batch = SpecFrames.sales.batches[0]

    io = IO::Memory.new
    properties = Parquet::File::Properties::WriterProperties.builder.build
    properties.key_value_metadata = [
      Parquet::File::Metadata::KeyValue.new("pandas", %({"index_columns":[]})),
    ]
    writer = Parquet::Arrow::ArrowWriter.try_new(io, schema, properties)
    writer.write(batch)
    writer.close
    io.rewind

    metadata = Prism.read_parquet(io).schema.metadata
    metadata.get("pandas").should eq(%({"index_columns":[]}))
    # The embedded schema is a hint the reader consumes; it is not data.
    metadata.get("ARROW:schema").should be_nil
  end

  it "keeps metadata on the verbs that preserve a table's identity" do
    frame = tagged_sales

    {
      "select"         => frame.select("qty"),
      "with_column"    => frame.with_column("double", col("qty") * lit(2_i64)),
      "drop"           => frame.drop("price"),
      "rename"         => frame.rename("price", "cost"),
      "with_row_index" => frame.with_row_index,
      "cast"           => frame.cast({"qty" => Arrow::DataType.int32}),
      "filter"         => frame.filter(col("qty") > lit(1_i64)),
    }.each do |name, result|
      result.schema.metadata.get("owner").should eq("warehouse"), name
    end
  end

  it "agrees with the lazy plan schema" do
    frame = tagged_sales
    eager = frame.select("qty").with_column("double", col("qty") * lit(2_i64))
    lazy = frame.lazy.select("qty").with_column("double", col("qty") * lit(2_i64))

    lazy.schema.should eq(eager.schema)
    lazy.collect.schema.should eq(eager.schema)
  end

  it "survives the other schema-carrying surfaces" do
    frame = tagged_sales
    expected = Arrow::Metadata.new({"owner" => "warehouse", "version" => "3"})

    file = IO::Memory.new
    Prism.write_ipc(file, frame)
    file.rewind
    Prism.read_ipc(file).schema.metadata.should eq(expected)

    stream = IO::Memory.new
    Prism.write_ipc(stream, frame, stream: true)
    stream.rewind
    Prism.read_ipc(stream, stream: true).schema.metadata.should eq(expected)

    frame.to_arrow.schema.metadata.should eq(expected)
    Prism.from_arrow(frame.to_arrow).schema.metadata.should eq(expected)

    csv = IO::Memory.new
    Prism.write_csv(csv, frame)
    csv.rewind
    # An explicit schema carries its own metadata through the header reordering.
    Prism.read_csv(csv, schema: frame.schema).schema.metadata.should eq(expected)
  end
end
