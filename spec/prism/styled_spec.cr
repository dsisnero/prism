require "../spec_helper"
require "../../src/prism/lipgloss"

private def styled_frame : Prism::DataFrame
  SpecFrames.sales
end

# Force a colorless profile so the rendering is deterministic in any terminal.
private def plain_colors(&)
  renderer = Lipgloss::StyleRenderer.default
  previous = renderer.color_profile
  begin
    renderer.color_profile = Colorprofile::Profile::ASCII
    yield
  ensure
    renderer.color_profile = previous
  end
end

describe Prism::Styled do
  it "renders a bordered table with the shape line" do
    rendered = plain_colors { Prism::Styled.render(styled_frame) }

    rendered.lines.first.should eq("shape: (5, 3)")
    rendered.should contain("┌")
    rendered.should contain("└")
    rendered.should contain("region")
    rendered.should contain("east")
    rendered.should contain("f64")
  end

  it "puts a separator under the header and the dtype row first" do
    rendered = plain_colors { Prism::Styled.render(styled_frame) }
    lines = rendered.lines

    # lines[0] is the shape line, lines[1] the top border.
    lines[2].should contain("region")
    lines[3].should contain("├")
    lines[4].should contain("f64")
  end

  it "emits no ANSI escapes under a colorless profile" do
    rendered = plain_colors { Prism::Styled.render(styled_frame) }

    rendered.includes?("\e[").should be_false
  end

  it "shares selection and truncation with the plain renderer" do
    rendered = plain_colors do
      Prism::Styled.render(styled_frame, max_rows: 2, max_cols: 2)
    end

    rendered.should contain("...")
    rendered.lines.size.should be < styled_frame.to_s(max_rows: 2, max_cols: 2).lines.size + 4
  end

  it "is available as a DataFrame method" do
    plain_colors do
      styled_frame.to_styled.should eq(Prism::Styled.render(styled_frame))
    end
  end

  it "honours the border argument" do
    rendered = plain_colors do
      Prism::Styled.render(styled_frame, border: Lipgloss::Border.rounded)
    end

    rendered.should contain("╭")
  end

  describe "display matrix" do
    it "renders a frame with no columns as its shape alone" do
      frame = Prism::DataFrame.new(
        Arrow::Schema.new([] of Arrow::Field), [] of Arrow::RecordBatch
      )

      plain_colors { Prism::Styled.render(frame) }.should eq("shape: (0, 0)")
    end

    it "draws every border with one display width per line" do
      borders = {
        "normal"  => Lipgloss::Border.normal,
        "rounded" => Lipgloss::Border.rounded,
        "thick"   => Lipgloss::Border.thick,
        "double"  => Lipgloss::Border.double,
        "hidden"  => Lipgloss::Border.hidden,
        "block"   => Lipgloss::Border.block,
      }

      borders.each do |label, border|
        rendered = plain_colors { Prism::Styled.render(styled_frame, border: border) }
        widths = rendered.lines[1..].map { |line| Ansi.string_width(line) }.uniq

        widths.size.should eq(1), "#{label}: #{widths.inspect}"
      end
    end

    it "aligns a wide cell by terminal width" do
      frame = Prism.from_columns({
        "s" => Arrow::StringArray.from_values(["日本語", "abc"]),
      })

      rendered = plain_colors { Prism::Styled.render(frame) }
      widths = rendered.lines[1..].map { |line| Ansi.string_width(line) }.uniq

      widths.size.should eq(1)
      rendered.should contain("日本語")
    end

    it "escapes control characters, so a cell cannot split a box line" do
      frame = Prism.from_columns({
        "s" => Arrow::StringArray.from_values(["a\nb", "ok"]),
      })

      rendered = plain_colors { Prism::Styled.render(frame) }
      lines = rendered.lines

      # shape + top + header + separator + dtypes + two rows + bottom
      lines.size.should eq(8)
      rendered.should contain("a\\nb")
      lines[1..].map { |line| Ansi.string_width(line) }.uniq.size.should eq(1)
    end

    it "shares the window and truncation with the plain renderer" do
      frame = Prism.from_columns({
        "n" => Arrow::Int64Array.from_values((0_i64...8_i64).to_a),
      })

      rendered = plain_colors { Prism::Styled.render(frame, max_rows: 3) }
      # An odd limit keeps the extra row at the head (Phase 51).
      rendered.should contain("0")
      rendered.should contain("...")
      rendered.should contain("7")
      # shape + top + header + separator + dtypes + 2 head + ellipsis + 1 tail + bottom
      rendered.lines.size.should eq(10)

      text = plain_colors do
        Prism::Styled.render(
          Prism.from_columns({"s" => Arrow::StringArray.from_values(["abcdefghij"])}),
          max_string: 4,
        )
      end
      text.should contain("a...")
      text.should_not contain("abcdefgh")
    end

    it "falls back to a labelled first row beyond sixteen headers" do
      sixteens = {} of String => Arrow::ArrayBase
      16.times { |index| sixteens["c#{index}"] = Arrow::Int64Array.from_values([index.to_i64]) }
      seventeens = {} of String => Arrow::ArrayBase
      17.times { |index| seventeens["c#{index}"] = Arrow::Int64Array.from_values([index.to_i64]) }

      with_header = plain_colors do
        Prism::Styled.render(Prism.from_columns(sixteens), max_cols: 20)
      end
      labelled = plain_colors do
        Prism::Styled.render(Prism.from_columns(seventeens), max_cols: 20)
      end

      # A real header row carries the separator under it; the labelled fallback
      # stacks the header as the first data row and has none.
      with_header.lines.size.should eq(7)
      with_header.should contain("├")
      labelled.lines.size.should eq(6)
      labelled.should_not contain("├")
      labelled.should contain("c16")
    end

    it "renders a header-only frame without data rows" do
      frame = Prism.from_columns({
        "a" => Arrow::Int64Array.from_values([] of Int64),
        "b" => Arrow::StringArray.from_values([] of String),
      })

      rendered = plain_colors { Prism::Styled.render(frame) }
      lines = rendered.lines

      # shape + top + header + separator + dtypes + bottom
      lines.size.should eq(6)
      rendered.should contain("shape: (0, 2)")
    end
  end
end
