module Prism
  # How one Arrow schema differs from another, in words.
  #
  # A frame rejects a batch whose schema disagrees with its own, and `concat`
  # rejects a frame that disagrees with the first one. Both used to answer with
  # the column *names* of each side, so a dtype or nullability difference read
  # `(batch: ["v"], frame: ["v"])` — two identical lists describing a real
  # difference. One diff keeps both answers in step and names the column.
  module SchemaDiff
    extend self

    # The first difference in column names or dtypes, or `nil` when there is
    # none. This is the part every frame must satisfy, rows or not.
    def columns(reference : Arrow::Schema, actual : Arrow::Schema) : String?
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

    # The first difference beyond names and dtypes — nullability, then field
    # metadata — for a pair that already agrees on `columns`.
    def rows(reference : Arrow::Schema, actual : Arrow::Schema) : String?
      reference.fields.to_a.zip(actual.fields.to_a).each do |(field, other)|
        next if field.nullable? == other.nullable?

        return "column #{field.name}: expected #{nullability(field)}, got #{nullability(other)}"
      end

      unless reference == actual
        reference.fields.to_a.zip(actual.fields.to_a).each do |(field, other)|
          next if field == other

          return "column #{field.name}: field metadata differs"
        end
      end

      nil
    end

    # Whatever differs, in the order a reader cares about: names and dtypes,
    # then nullability and field metadata.
    def difference(reference : Arrow::Schema, actual : Arrow::Schema) : String?
      columns(reference, actual) || rows(reference, actual)
    end

    private def nullability(field : Arrow::Field) : String
      field.nullable? ? "nullable" : "non-null"
    end
  end
end
