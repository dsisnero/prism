module Prism
  # Wraps an existing Arrow batch as a frame without copying.
  def self.from_arrow(batch : Arrow::RecordBatch) : DataFrame
    DataFrame.new(batch.schema, [batch])
  end

  # Wraps existing Arrow batches, keeping their chunking.
  #
  # Without `schema` the frame's schema is the **union** of the batches': names
  # and dtypes must agree, and a column is nullable when any batch declares it
  # so. That matters because `Arrow::RecordBatch.from_columns` infers a field
  # from the data, so a chunk that happens to contain no nulls declares a
  # non-null field even when another chunk of the same column has nulls.
  #
  # `schema` is only required when `batches` is empty; it lets an empty frame
  # still answer `#column_names` and `#dtypes`. When given, it is the contract: a
  # batch may be stricter than it (a non-null field under a nullable one, with no
  # nulls, is restamped) but not looser. Raises `Prism::SchemaError` when a batch
  # disagrees with that contract or with the rest.
  def self.from_batches(
    batches : Enumerable(Arrow::RecordBatch),
    *,
    schema : Arrow::Schema? = nil,
  ) : DataFrame
    list = batches.to_a
    if list.empty?
      DataFrame.new(schema || Arrow::Schema.empty, [] of Arrow::RecordBatch)
    elsif schema
      DataFrame.new(schema, list)
    else
      combined = list.first.schema
      list.each_with_index do |batch, index|
        next if batch.schema == combined

        widened = SchemaDiff.union(combined, batch.schema)
        unless widened
          difference = SchemaDiff.difference(combined, batch.schema) || "schema differs"
          raise SchemaError.new(
            "batch #{index} schema does not match the frame schema (#{difference})"
          )
        end
        combined = widened
      end
      DataFrame.new(combined, list)
    end
  end

  # Builds a frame from a Hash of named Arrow arrays.
  def self.from_columns(
    columns : Hash(String | Symbol, Arrow::ArrayBase),
    *,
    row_count : Int32? = nil,
  ) : DataFrame
    from_arrow(Arrow::RecordBatch.from_columns(columns, row_count: row_count))
  end

  # Builds a frame from a NamedTuple of Arrow arrays.
  def self.from_columns(
    columns : NamedTuple,
    *,
    row_count : Int32? = nil,
  ) : DataFrame
    from_arrow(Arrow::RecordBatch.from_columns(columns, row_count: row_count))
  end
end
