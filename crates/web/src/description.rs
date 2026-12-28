//! Descriptions of jobs and stages, which can hold a little HTML: Spark's `makeDescription`.
use crate::text::{escape, text};
use maud::{Markup, PreEscaped, html};
use roxmltree::{Document, Node};

/// More levels than any description needs, and few enough for the stack.
const MAX_DEPTH: usize = 100;

/// Links, spans and line breaks stay when all is well-formed and every link starts with a slash.
/// Otherwise the whole description is plain text. `base` goes in front of the links.
pub fn show(description: &str, base: &str) -> Markup {
    let source = wrap(description);
    let shown = parse(&source).map(|document| {
        let mut out = String::new();
        write(document.root_element(), base, &mut out);
        PreEscaped(out)
    });
    shown.unwrap_or_else(|| html! { span.description-input { (text(description)) } })
}

/// Without the tags.
pub fn plain(description: &str) -> String {
    let source = wrap(description);
    let Some(document) = parse(&source) else { return description.to_owned() };
    document.descendants().filter(Node::is_text).filter_map(|node| node.text()).collect()
}

fn wrap(description: &str) -> String {
    format!("<span class=\"description-input\">{description}</span>")
}

fn parse(source: &str) -> Option<Document<'_>> {
    // The parser compares all names and attributes of an element with each other, so a description
    // with thousands of them would take minutes.
    if declares_names(source) || source.split('<').any(|tag| tag.matches('=').count() > 1000) {
        return None;
    }
    let document = Document::parse(source).ok()?;
    let mut depth = vec![0; document.descendants().count()];
    for node in document.descendants() {
        let level = node.parent().map_or(0, |parent| depth[parent.id().get_usize()] + 1);
        depth[node.id().get_usize()] = level;
        let known = |name: &str| ["a", "span", "br"].contains(&name);
        let fits = node.is_root()
            || node.is_text()
            || (known(node.tag_name().name())
                && node.attributes().all(|one| ["class", "href"].contains(&one.name())));
        let link = node.has_tag_name("a").then(|| node.attribute("href")).flatten();
        if !fits || level > MAX_DEPTH || link.is_some_and(|link| !link.starts_with('/')) {
            return None;
        }
    }
    Some(document)
}

/// Whether there is an attribute such as `xmlns:a="b"`, or text that looks like one.
fn declares_names(source: &str) -> bool {
    source
        .match_indices("xmlns")
        .any(|(at, name)| source[at + name.len()..].trim_start().starts_with([':', '=']))
}

fn write(node: Node, base: &str, out: &mut String) {
    if node.is_text() {
        out.push_str(&escape(node.text().unwrap_or_default()));
    }
    if !node.is_element() {
        return;
    }
    let name = node.tag_name().name();
    out.extend(["<", name]);
    for attribute in node.attributes() {
        let value = match attribute.name() {
            "href" => {
                let value = attribute.value();
                let path = value.strip_prefix('/').unwrap_or(value);
                format!("{}/{path}", base.strip_suffix('/').unwrap_or(base))
            }
            _ => attribute.value().to_owned(),
        };
        out.extend([" ", attribute.name(), "=\"", &escape(&value), "\""]);
    }
    // An element without content ends in "/>", which browsers ignore, so it holds all that comes
    // after it.
    if !node.has_children() {
        out.push_str("/>");
        return;
    }
    out.push('>');
    node.children().for_each(|child| write(child, base, out));
    out.extend(["</", name, ">"]);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_links_and_spans() {
        let shown = show("a <a href=\"/jobs?x=1&amp;y=2\">b</a><br/>", "/history/app");
        assert_eq!(
            shown.into_string(),
            "<span class=\"description-input\">a \
             <a href=\"/history/app/jobs?x=1&amp;y=2\">b</a><br/></span>"
        );
        assert_eq!(plain("a <a href=\"/jobs\">b</a><br/> c"), "a b c");
        assert_eq!(plain("<a href=\"/jobs\">xmlns</a>"), "xmlns");
    }

    #[test]
    fn anything_else_is_plain_text() {
        let deep = format!("{}x{}", "<span>".repeat(5000), "</span>".repeat(5000));
        for text in [
            "a < b",
            "<b>bold</b>",
            "<a href=\"http://x.com\">x</a>",
            "<a href=\"/x\" onclick=\"y\">x</a>",
            "</span><span>",
            &deep,
            "a<!-- b -->",
            "a<?b c?>",
            "<a xmlns:x=\"y\">x</a>",
        ] {
            let expected = format!("<span class=\"description-input\">{}</span>", escape(text));
            assert_eq!(show(text, "").into_string(), expected);
            assert_eq!(plain(text), text);
        }
    }

    #[test]
    fn large_ones_take_no_time() {
        let names = |start: &str| (0..60_000).map(|at| format!("{start}{at}=\"\" ")).collect();
        let start = std::time::Instant::now();
        for attributes in [names("xmlns:a"), names("a")] as [String; 2] {
            let text = format!("<a {attributes}>x</a>").repeat(5);
            assert_eq!(plain(&text), text);
        }
        assert!(start.elapsed().as_secs() < 5, "{:?}", start.elapsed());
    }
}
