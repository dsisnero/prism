module Prism
  # Stacks frames vertically.
  #
  # Column names, dtypes and field metadata must match exactly. Nullability is
  # **unioned**: a column is nullable when any input that carries rows is. Arrow
  # allows a nullable field to hold no nulls (`RecordBatch.new` only rejects the
  # other direction), so relabelling a non-null input is lossless, and the
  # alternative made a computed non-null column — an aggregate over a full column
  # since Phase 44 — unappendable to the same column read from a file. A zero-row
  # frame contributes nothing, so it forces neither a flag nor a violation.
  #
  # Collapses to one batch: concatenating chunks is the point of the operation.
  # A failure names the column and the difference — the names-only message this
  # replaced printed two identical lists when the schemas differed in dtype.
  def self.concat(frames : Enumerable(DataFrame)) : DataFrame
    list = frames.to_a
    raise ArgumentError.new("concat needs at least one frame") if list.empty?

    # The first frame with rows decides the names, dtypes and metadata, so a
    # nullable seed does not become the output; with only empty frames the first
    # one does.
    base = (list.find { |frame| frame.row_count > 0 } || list.first).schema
    batches = [] of Arrow::RecordBatch

    list.each_with_index do |frame, index|
      if difference = concat_dtype_difference(base, frame.schema)
        raise SchemaError.new("cannot concatenate frame #{index}: #{difference}")
      end
      next if frame.row_count == 0

      if difference = concat_metadata_difference(base, frame.schema)
        raise SchemaError.new("cannot concatenate frame #{index}: #{difference}")
      end
      batches << frame.to_arrow
    end

    schema = unioned_schema(base, list)
    DataFrame.new(schema, batches.empty? ? [] of Arrow::RecordBatch : [Arrow.concat_batches(schema, batches)])
  end

  # `base` with every column the row-carrying frames call nullable marked
  # nullable. A nullable field may hold no nulls, so the wider flag is always the
  # safe one; the tighter one is only safe when every input agrees.
  private def self.unioned_schema(base : Arrow::Schema, frames : Array(DataFrame)) : Arrow::Schema
    with_rows = frames.select { |frame| frame.row_count > 0 }
    return base if with_rows.empty?

    fields = base.fields.to_a.map_with_index do |field, index|
      next field if field.nullable?
      next field unless with_rows.any?(&.schema.fields[index].nullable?)

      field.with_nullable(true)
    end

    Arrow::Schema.new(fields)
  end

  # How `actual` differs from `reference` in names or dtypes, or `nil` when it
  # does not. This is the part every frame must satisfy, rows or not.
  private def self.concat_dtype_difference(
    reference : Arrow::Schema,
    actual : Arrow::Schema,
  ) : String?
    expected = reference.fields.to_a
    got = actual.fields.to_a

    expected.each_with_index do |field, index|
      other = got[index]?
      return "missing column #{field.name.inspect}" if other.nil?

      if other.name != field.name
        return "column #{index}: expected #{field.name.inspect}, got #{other.name.inspect}"
      end
      if other.data_type != field.data_type
        return "column #{field.name}: #{field.data_type} vs #{other.data_type}"
      end
    end
    return "unexpected column #{got[expected.size].name.inspect}" if got.size > expected.size

    nil
  end

  # How `actual` differs from `reference` in field metadata, for a frame that
  # carries rows. Nullability is unioned rather than compared, so the flags are
  # normalised away before the metadata comparison.
  private def self.concat_metadata_difference(
    reference : Arrow::Schema,
    actual : Arrow::Schema,
  ) : String?
    reference.fields.to_a.zip(actual.fields.to_a).each do |(field, other)|
      next if field.with_nullable(true) == other.with_nullable(true)

      return "column #{field.name}: field metadata differs"
    end

    nil
  end

  class DataFrame
    # Concatenates columns side by side. Row counts must match and names must
    # not collide.
    def hstack(other : DataFrame) : DataFrame
      unless row_count == other.row_count
        raise ArgumentError.new(
          "hstack needs equal row counts (got #{row_count} and #{other.row_count})"
        )
      end

      right_batch = other.to_arrow
      clashes = right_batch.schema.fields.to_a.select do |field|
        column_names.includes?(field.name)
      end
      raise DuplicateColumn.new(clashes.first.name) unless clashes.empty?

      schema = Arrow::Schema.new(
        @schema.fields.to_a + right_batch.schema.fields.to_a
      )
      batch = Arrow::RecordBatch.try_new(schema, to_arrow.columns + right_batch.columns)

      DataFrame.new(schema, [batch])
    end
  end
end
