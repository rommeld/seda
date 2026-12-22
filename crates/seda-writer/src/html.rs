/// Rendered HTML. Escape text with [`Html::text`] or interpolate it into Maud.
/// Maud escapes HTML text and quoted attributes, not URLs or script expressions.
#[derive(Clone, Debug, Default)]
pub struct Html(String);

impl Html {
    pub fn text(text: &str) -> Self {
        Self::from_maud(maud::html! { (text) })
    }

    pub fn from_maud(markup: maud::Html) -> Self {
        Self(markup.into_string())
    }

    /// Only pass markup whose entire contents you trust.
    pub fn trusted_markup(markup: String) -> Self {
        Self(markup)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn into_string(self) -> String {
        self.0
    }
}

impl maud::ToHtml for Html {
    fn append_html_to(&self, output: &mut maud::Output) {
        output.push_already_escaped(self.as_str());
    }
}
