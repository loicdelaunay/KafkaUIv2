//! Tiny line chart for dashboard cards.

use gpui_kit::*;

/// Draws `values` (oldest first) as a line with a soft area underneath.
pub fn sparkline(values: Vec<f64>, color: Hsla) -> impl IntoElement {
    canvas(
        move |_, _, _| {},
        move |bounds, _, window, _| {
            if values.len() < 2 {
                return;
            }
            let min = values.iter().cloned().fold(f64::INFINITY, f64::min);
            let max = values.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
            let range = if (max - min).abs() < f64::EPSILON { 1.0 } else { max - min };
            let width = f32::from(bounds.size.width);
            let height = f32::from(bounds.size.height);
            let step = width / (values.len() - 1) as f32;
            let pt = |index: usize, value: f64| {
                let x = bounds.origin.x + px(index as f32 * step);
                let y = bounds.origin.y + px(height - 2. - ((value - min) / range) as f32 * (height - 4.));
                point(x, y)
            };
            // Area.
            let mut area = PathBuilder::fill();
            area.move_to(pt(0, min).map_y(|_| bounds.origin.y + bounds.size.height));
            for (index, value) in values.iter().enumerate() {
                area.line_to(pt(index, *value));
            }
            area.line_to(gpui_kit::point(bounds.origin.x + bounds.size.width, bounds.origin.y + bounds.size.height));
            area.close();
            if let Ok(path) = area.build() {
                window.paint_path(path, color.opacity(0.14));
            }
            // Line.
            let mut line = PathBuilder::stroke(px(2.));
            line.move_to(pt(0, values[0]));
            for (index, value) in values.iter().enumerate().skip(1) {
                line.line_to(pt(index, *value));
            }
            if let Ok(path) = line.build() {
                window.paint_path(path, color);
            }
        },
    )
    .w_full()
    .h(px(36.))
}

trait MapY {
    fn map_y(self, f: impl FnOnce(Pixels) -> Pixels) -> Self;
}

impl MapY for Point<Pixels> {
    fn map_y(self, f: impl FnOnce(Pixels) -> Pixels) -> Self {
        Point { x: self.x, y: f(self.y) }
    }
}
