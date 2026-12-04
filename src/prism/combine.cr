module Prism
  # Stacks frames vertically.
  #
  # Column names and dtypes must match exactly. Nullability is **unioned**, not
  # compared: a column is nullable in the result when any frame that carries rows
  # declares it so, because a frame whose column has nulls can only be described
  # by a nullable field. A zero-row frame contributes nothing (its schema is
  # never the reason a column widens), so the common "concat the results, starting
  # from an empty seed" pattern still keeps a non-null column non-null.
  #
  # Collapses to one batch: concatenating chunks is the point of the operation.
  # A failure names the column and the difference — the names-only message this
  # replaced printed two identical lists when the schemas differed in dtype.
  def self.concat(frames : Enumerable(DataFrame)) : DataFrame
    list = frames.to_a
    raise ArgumentError.new("concat needs at least one frame") if list.empty?

    # The first frame with rows decides the names and dtypes, so a nullable seed
    # does not become the output schema; with only empty frames the first one
    # does. Nullability is then widened by every frame that has rows.
    schema = (list.find { |frame| frame.row_count > 0 } || list.first).schema
    batches = [] of Arrow::RecordBatch

    list.each_with_index do |frame, index|
      if difference = SchemaDiff.columns(schema, frame.schema)
        raise SchemaError.new("cannot concatenate frame #{index}: #{difference}")
      end
      next if frame.row_count == 0

      unless widened = SchemaDiff.union(schema, frame.schema)
        difference = SchemaDiff.rows(schema, frame.schema) || "field metadata differs"
        raise SchemaError.new("cannot concatenate frame #{index}: #{difference}")
      end
      schema = widened
      batches << frame.to_arrow
    end

    DataFrame.new(schema, batches.empty? ? [] of Arrow::RecordBatch : [Arrow.concat_batches(schema, batches)])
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
      # A record batch needs a column or an explicit row count, and a frame made
      # of two column-less frames has neither; it is the empty frame.
      return DataFrame.new(schema, [] of Arrow::RecordBatch) if schema.fields.empty?

      batch = Arrow::RecordBatch.try_new(schema, to_arrow.columns + right_batch.columns)

      DataFrame.new(schema, [batch])
    end
  end
end
