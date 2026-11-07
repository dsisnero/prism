# Interactive table viewer — the TUI counterpart to `DataFrame#to_styled`.
#
#     crystal run examples/viewer.cr
#
# Needs the development dependencies (`make install`): `bubbletea` runs the event
# loop, `bubbles` provides the table viewport, `ultraviolet` the terminal.
# Keys: arrows / page up / page down scroll, `q` or ctrl+c quits.
require "../src/prism"
require "../src/prism/bubbles"
require "bubbletea"
require "ultraviolet"

include Prism::DSL

ROWS = 200

def sales : Prism::DataFrame
  rng = Random.new(7)
  regions = ["north", "south", "east", "west"]

  Prism.from_columns({
    order_id: Arrow::Int64Array.from_values(Array.new(ROWS, &.to_i64)),
    region:   Arrow::StringArray.from_values(Array.new(ROWS) { regions[rng.rand(regions.size)] }),
    price:    Arrow::Float64Array.from_values(Array.new(ROWS) { (rng.next_float * 100.0).round(2) }),
    qty:      Arrow::Int64Array.from_values(Array.new(ROWS) { rng.rand(1..9).to_i64 }),
  })
end

class Viewer
  include Bubbletea::Model

  @table : Bubbles::Table::Model

  def initialize(frame : Prism::DataFrame)
    @title = "Prism viewer — #{frame.row_count} rows, #{frame.column_names.size} columns"
    # The adapter sizes the viewport from the cells (a zero width would render
    # only the header) and formats them exactly like `DataFrame#to_s`.
    @table = frame.to_bubbles_table(dtypes: true, height: 18)
  end

  def init : Bubbletea::Cmd?
    nil
  end

  def update(msg : Tea::Msg)
    case msg
    when Bubbletea::KeyPressMsg
      return {self, Bubbletea.quit} if {"q", "ctrl+c"}.includes?(msg.string)

      @table = @table.update(msg).first
    when Bubbletea::WindowSizeMsg
      @table.set_height(Math.max(msg.height - 6, 3))
    end

    {self, nil}
  end

  def view : Bubbletea::View
    Bubbletea::View.new("#{@title}\n\n#{@table.view}\n\narrows/page scroll · q quits")
  end
end

program = Bubbletea.new_program(Viewer.new(sales), Bubbletea.with_alt_screen)
_model, error = program.run
if error
  STDERR.puts "viewer failed: #{error.message}"
  exit 1
end
