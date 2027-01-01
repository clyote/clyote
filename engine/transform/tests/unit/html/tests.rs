//! `html_to_markdown`: what a page gives, and that no page makes it fail or take long.

use proptest::prelude::*;

/// The Markdown of a page with no limit on its size.
fn to_markdown(html: &str) -> String {
    super::to_markdown(html, usize::MAX).expect("no Markdown passes this")
}

fn check(html: &str, markdown: &str) {
    assert_eq!(to_markdown(html), markdown, "for {html:?}");
}

#[test]
fn headings_paragraphs_and_emphasis() {
    check(
        "<h1>Title</h1><p>Hello <b>bold</b> and <i>it</i>.</p>\n<h3>Next<br>line</h3>",
        "# Title\n\nHello **bold** and *it*.\n\n### Next line",
    );
    check(
        "<p><strong> </strong>a <em></em>b <del>c</del></p>",
        "a b ~~c~~",
    );
    check("plain  text\n\n  only", "plain text only");
}

#[test]
fn lists_keep_their_items_and_their_depth() {
    check(
        "<ul>\n <li>one</li>\n <li>two<ul><li>deep</li></ul></li>\n</ul>\
         <ol start=\"3\"><li><p>c</p></li><li>d</li></ol>",
        "- one\n- two\n  - deep\n\n3. c\n4. d",
    );
}

#[test]
fn links_keep_their_address() {
    check(
        "<p>See <a href=\"https://example.com/a b\">the docs</a>, <a href='/rel?a=1&copy=2'>rel</a> \
         <a href=\"#x\">here</a> <a href=\"java\nscript:alert(1)\">no</a> <a href=\"/e\"></a>.</p>",
        "See [the docs](https://example.com/a%20b), [rel](/rel?a=1&copy=2) here no .",
    );
    check(
        "<h2>Install <a class=\"headerlink\" href=\"#install\">¶</a></h2><p>x</p>",
        "## Install\n\nx",
    );
    check(
        "<a href=\"/c\"><h2>Card</h2><p>About it</p></a>",
        "## [Card](/c)\n\nAbout it",
    );
}

#[test]
fn only_addresses_of_the_allowed_schemes_and_relative_ones_are_written() {
    for href in [
        "javascript:alert(1)",
        "JavaScript:alert(1)",
        "javascript&colon;alert(1)",
        "java&Tab;script:alert(1)",
        "java&NewLine;script:alert(1)",
        "javascript\\:alert(1)",
        "java&amp;#x73;cript:alert(1)",
        "javascript&#58alert(1)",
        "data&colon;text/html,x",
        "data:text/html,x",
        "vbscript\\:x",
        "file:///etc/passwd",
        ":x",
    ] {
        let markdown = to_markdown(&format!("<a href=\"{href}\">x</a>"));
        // Either no link, or one that no renderer can read as a scheme.
        if markdown != "x" {
            let address = markdown.strip_prefix("[x](").expect("a link");
            let start = address.split(['/', '?', '#']).next().unwrap_or_default();
            assert!(
                !start.contains([':', '\\']) && !start.contains("&colon;") && !start.contains("&#"),
                "{href:?} gave {markdown:?}"
            );
        }
    }
    for (href, written) in [
        (
            "https://a.example/p?q=1&r=2#s",
            "https://a.example/p?q=1&r=2#s",
        ),
        ("HTTP://a.example", "HTTP://a.example"),
        ("mailto:a@b.example", "mailto:a@b.example"),
        ("tel:+1-555", "tel:+1-555"),
        ("../up/a:b", "../up/a:b"),
        ("//host.example/x", "//host.example/x"),
        ("page?at=10:30", "page?at=10:30"),
        ("page?x=1&#top", "page?x=1&#top"),
        ("page?x=1&amp;#xyz", "page?x=1&#xyz"),
        ("page?x=1&#", "page?x=1&#"),
        ("a&amp;#58;b", "a%26#58;b"),
        ("a&amp;#X3a;b", "a%26#X3a;b"),
        ("a&amp;lt;b", "a%26lt;b"),
        ("a`b\\c", "a%60b%5Cc"),
    ] {
        check(
            &format!("<a href=\"{href}\">x</a>"),
            &format!("[x]({written})"),
        );
    }
}

#[test]
fn a_sign_that_links_to_its_own_place_leaves_the_words_apart() {
    for sign in ["#", "¶", "§"] {
        check(
            &format!("<p>One</p><p><a href=\"#x\">{sign}</a>Two</p>"),
            "One\n\nTwo",
        );
        check(
            &format!("<p>Step <a href=\"#x\">{sign}</a>two</p>"),
            "Step two",
        );
        check(&format!("<a href=\"#x\">{sign}</a>Two"), "Two");
        // At the start of a heading, an item or a quote, whose marker stays for the next word.
        check(
            &format!("<h2><a href=\"#x\">{sign}</a>Title</h2>"),
            "## Title",
        );
        check(
            &format!("<ul><li><a href=\"#x\">{sign}</a>One</li></ul>"),
            "- One",
        );
        check(
            &format!("<blockquote><p>a</p><p><a href=\"#x\">{sign}</a>b</p></blockquote>"),
            "> a\n>\n> b",
        );
        check(&format!("<h2><a href=\"#x\">{sign}</a></h2><p>x</p>"), "x");
    }
}

#[test]
fn a_link_to_a_place_of_the_page_keeps_any_other_text() {
    check("<a href=\"#x\">C#</a> and", "C# and");
    check("<a href=\"#x\"># one</a>", "# one");
}

#[test]
fn code_is_kept_as_written() {
    check(
        "<pre><code class=\"language-rust\">fn main() {\n\n    a(\"x &amp; y\");\n}\n</code></pre>\
         <p>Use <code>a  b</code> and <code>`x`</code></p>",
        "```rust\nfn main() {\n\n    a(\"x & y\");\n}\n```\n\nUse `a b` and `` `x` ``",
    );
    check(
        "<pre><div>one</div><div><span>two</span></div></pre>",
        "```\none\ntwo\n```",
    );
}

#[test]
fn tables_are_markdown_tables() {
    check(
        "<table><caption>Prices</caption><thead><tr><th>Item</th><th>Price</th></tr></thead>\
         <tbody><tr><td>A|B</td><td><b>1</b></td></tr><tr><td></td><td><p>2</p></td></tr></tbody>\
         </table><p>after</p>",
        "Prices\n\n| Item | Price |\n| --- | --- |\n| A\\|B | **1** |\n| | 2 |\n\nafter",
    );
}

#[test]
fn words_of_a_list_in_a_cell_or_a_heading_stay_apart() {
    for items in [
        "<li>One<br>Two</li>",
        "<li><p>One</p><p>Two</p></li>",
        "<li><div>One</div><div>Two</div></li>",
        "<li>One</li><li>Two</li>",
    ] {
        check(
            &format!("<table><tr><td><ul>{items}</ul></td></tr></table>"),
            "| One Two |\n| --- |",
        );
    }
    // A cell that no table holds does not end the heading it stands in.
    check("<h2>a<td><h3>b<br>c</h3></td></h2>", "## a b c");
    check("<h2><li>One</li></h2>", "## One");
}

#[test]
fn what_a_browser_shows_apart_is_not_joined() {
    check(
        "<p><select><option>npm</option><option>yarn</option></select></p>",
        "npm yarn",
    );
    check(
        "<select><optgroup label=OS><option>Linux<option>macOS</optgroup></select>",
        "Linux macOS",
    );
    check(
        "<button>Save</button><button>Cancel</button>",
        "Save Cancel",
    );
    check(
        "<table><tr><td>a<hr>b</td></tr></table>",
        "| a b |\n| --- |",
    );
    check("<search>Find</search>it", "Find\n\nit");
    check("<listing>a\n b</listing>", "```\na\n b\n```");
    let deep = "<div>".repeat(256);
    check(&format!("{deep}<option>npm<option>yarn"), "npm yarn");
}

#[test]
fn a_box_between_words_keeps_them_apart() {
    check(
        "<label><input type=radio>Yes</label><label><input type=radio>No</label>",
        "Yes No",
    );
    check(
        "<span>Home</span><svg><path/></svg><span>Docs</span>",
        "Home Docs",
    );
    check(
        "a<img src=x.png alt=y>b<canvas></canvas>c<iframe></iframe>d<textarea>t</textarea>e",
        "a b c d e",
    );
    // What is not drawn keeps nothing apart, and code is as the page wrote it.
    check(
        "fo<input type=hidden>o<img hidden>t<img style=display:none>e<wbr>r",
        "footer",
    );
    check("<pre>a<img>b</pre>", "```\nab\n```");
}

#[test]
fn a_table_that_lays_a_page_out_is_read_as_blocks() {
    check(
        "<table><tr><td><h1>T</h1><p>body</p></td><td>side</td></tr></table>",
        "# T\n\nbody\n\nside",
    );
    check(
        "<table role=\"presentation\"><tr><td>a</td><td>b</td></tr></table>",
        "a\nb",
    );
}

#[test]
fn what_a_reader_does_not_see_is_dropped() {
    check(
        "<!doctype html><html><head><title>T</title><style>p{}</style></head><body>\
         <script>var a = \"</p><p>no\";</SCRIPT ><!-- c --><p hidden>h</p>\
         <p aria-hidden=\"true\">a</p><div style=\"color: red; display : NONE\">d<p>d2</p></div>\
         <template><p>t</p></template><svg><title>s</title><text>s2</text><style/></svg>\
         <noscript>n</noscript><dialog>x</dialog><p>seen</p></body></html>",
        "seen",
    );
    check(
        "<div popover>a</div><p POPOVER=\"manual\">b</p><span popover=hint>c</span><p>seen</p>",
        "seen",
    );
    // An open dialog is shown with `popover` too; the other attributes hide it as any element.
    check("<p>a</p><dialog open popover>b</dialog>", "a\n\nb");
    check("<p>a</p><DIALOG POPOVER=manual OPEN>b</DIALOG>", "a\n\nb");
    check("<p>a</p><dialog popover>b</dialog>", "a");
    check("<p>a</p><div open popover>b</div>", "a");
    check("<p>a</p><dialog open popover hidden>b</dialog>", "a");
    check("<ul><li hidden>a<li>b</ul><p hidden>x<p>y", "- b\n\ny");
    check(
        "<body style=\"display:none\"><p>still read</p></body>",
        "still read",
    );
    check("<p>a</p><script>never ends", "a");
}

/// In HTML the `/` of `<script/>` says nothing: what follows is the script.
#[test]
fn a_self_closing_tag_ends_an_element_only_in_xml_and_in_a_drawing() {
    for (hidden, end) in [
        ("<div hidden>", "</div>"),
        ("<div aria-hidden=true>", "</div>"),
        ("<div style=display:none>", "</div>"),
        ("<dialog>", "</dialog>"),
        ("<template>", "</template>"),
    ] {
        check(
            &format!("{hidden}<script/>{end}alert(1)</script>{end}after"),
            "after",
        );
    }
    // `</div>` is part of the template, which nothing ends.
    check("shown<div><template/>not shown</div>not shown", "shown");
    check("<div><canvas/>not shown</div>shown", "shown");
    check(
        "<svg><foreignObject><script/></foreignObject></svg>alert(1)</script>\
         </foreignObject></svg>after",
        "after",
    );
    check("a<svg/> <math><mi/><script/></math>b", "a b");
    check(
        "<?xml version=\"1.0\"?><html><body><script src=\"a.js\"/><title/><iframe/><textarea/>\
         <p>kept</p><div hidden=\"hidden\"/><p>also</p></body></html>",
        "kept\n\nalso",
    );
}

#[test]
fn the_guide_names_every_element_that_is_dropped_and_says_the_text_is_not_escaped() {
    let guide = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/operations/rag-web-pages.md"
    ))
    .expect("the guide");
    for name in [
        "script",
        "style",
        "title",
        "noscript",
        "noembed",
        "noframes",
        "iframe",
        "textarea",
        "xmp",
        "plaintext",
        "template",
        "canvas",
        "svg",
    ] {
        assert!(
            matches!(
                super::Kind::of(name),
                super::Kind::Raw | super::Kind::Dropped
            ),
            "{name}"
        );
        assert!(guide.contains(&format!("`{name}`")), "{name}");
    }
    assert!(guide.contains("it is not escaped"));
}

#[test]
fn what_stands_in_a_hidden_element_ends_nothing_around_it() {
    for (page, markdown) in [
        ("<p>a<template><p>secret</p></template>b</p>", "ab"),
        (
            "<ul><li>a<template><li>secret</li></template>b</li></ul>",
            "- ab",
        ),
        (
            "<p><a href=\"/x\">Go<svg><a>secret</a></svg> on</a></p>",
            "[Go on](/x)",
        ),
        ("<p>a<span hidden><p>secret</p></span>b</p>", "ab"),
        (
            "<table><tr><td>a<template><tr><td>secret</template></td></tr></table>",
            "| a |\n| --- |",
        ),
        ("<div><template></div>secret</template>b</div>", "b"),
        // A hidden element ends where the next of its kind starts, as a shown one does.
        ("<p hidden>secret<p>b", "b"),
        ("<ul><li hidden>secret<li>b</ul>", "- b"),
    ] {
        check(page, markdown);
    }
}

#[test]
fn quotes_breaks_and_references() {
    check(
        "<blockquote><p>one</p><p>two</p></blockquote><p>after</p>",
        "> one\n>\n> two\n\nafter",
    );
    check(
        "a<br>b<br/><br>c &nbsp; &copy &#x41;&#150; &unknown; x&amp;y 1 < 2",
        "a\nb\n\nc © A– &unknown; x&y 1 < 2",
    );
}

#[test]
fn broken_markup_is_read_as_far_as_it_can_be() {
    check(
        "<p>a<b>b<p>c</i></div>d<a href=\"/x\">e",
        "a**b**\n\ncd[e](/x)",
    );
    check("<p>a</p><div class=\"never closed>lost", "a");
    check("</", "</");
    check("<", "<");
    check("", "");
}

#[test]
fn words_stay_apart_where_an_element_past_the_depth_limit_ends() {
    let deep = "<div>".repeat(256);
    for (element, markdown) in [
        ("div", "One\n\nTwo"),
        ("section", "One\n\nTwo"),
        ("h2", "One\n\nTwo"),
        ("button", "One Two"),
    ] {
        check(&format!("{deep}<{element}>One</{element}>Two"), markdown);
    }
}

/// The end tags of what opened past the depth limit end that, and not what hides them.
#[test]
fn what_is_hidden_stays_hidden_past_the_depth_limit() {
    for (depth, hidden) in [
        (256, "<div hidden><div></div>LEAKED</div>"),
        (255, "<svg><svg></svg>LEAKED</svg>"),
        (256, "<svg><svg></svg>LEAKED</svg>"),
        (256, "<div hidden><div><div></div></div>LEAKED</div>"),
        (256, "<li hidden><ul><li></li></ul>LEAKED</li>"),
        (256, "<p hidden><span><p></p></span>LEAKED</p>"),
        // A stray end tag in a table or a template that is past the limit ends nothing.
        (256, "<div hidden><table></div>LEAKED</table></div>"),
        (256, "<div hidden><table><tr><td></div>LEAKED</table></div>"),
        (256, "<div hidden><template></div>LEAKED</template></div>"),
        (
            256,
            "<div hidden><template></table></div>LEAKED</template></div>",
        ),
        (
            256,
            "<div hidden><template><table></div></template>LEAKED</div>",
        ),
        (
            256,
            "<div hidden><table><template></table></template></div>LEAKED</table></div>",
        ),
        (256, "<div hidden><table></table></div>"),
        (
            255,
            "<section><div hidden><table></section>LEAKED</table></div>",
        ),
    ] {
        let page = format!("{}{hidden}seen", "<div>".repeat(depth));
        assert_eq!(to_markdown(&page), "seen", "{depth} and {hidden:?}");
    }
    // The hidden element is kept and the limit is passed inside it: the end tag in the table
    // takes none of the ends of the elements around it.
    let page = format!(
        "<div hidden>{}<table></div></table>{}LEAKED</div>seen",
        "<div>".repeat(255),
        "</div>".repeat(255),
    );
    assert_eq!(to_markdown(&page), "seen");
}

/// A `table` that starts in a table, outside its cells and its caption, ends that one, as in a
/// browser: the two tags are one table, and one end tag ends it. In a cell or the caption it is a
/// table of its own.
#[test]
fn a_table_directly_in_a_table_ends_it_under_and_past_the_depth_limit() {
    // At 254 the first table is kept and the second is past the limit; from 255 both are.
    for depth in [0, 254, 255, 256] {
        let deep = "<div>".repeat(depth);
        for (hidden, markdown) in [
            ("<div hidden><table><table></table></div>", "seen"),
            ("<div hidden><table><tr><table></table></div>", "seen"),
            ("<div hidden><table><tbody><table></table></div>", "seen"),
            (
                "<div hidden><table><tr><td></td></tr><table></table></div>",
                "seen",
            ),
            ("<div hidden><table><tr><td><table></table></div>", ""),
            ("<div hidden><table><caption><table></table></div>", ""),
        ] {
            let page = format!("{deep}{hidden}seen");
            assert_eq!(to_markdown(&page), markdown, "{depth} and {hidden:?}");
        }
    }
    assert_eq!(
        to_markdown("<table><tr><td>a</td></tr><table><tr><td>b</td></tr></table>c"),
        to_markdown("<table><tr><td>a</td></tr></table><table><tr><td>b</td></tr></table>c"),
    );
}

/// Only the end of the cell or the caption that is open leaves it: a `table` after any other end
/// tag is still a table of its own, whose end does not leave the hidden element early.
#[test]
fn an_end_tag_of_another_part_leaves_no_cell_or_caption_past_the_depth_limit() {
    for depth in [0, 253, 254, 255, 256] {
        let deep = "<div>".repeat(depth);
        for hidden in [
            "<caption></td>",
            "<caption></th></tr></tbody>",
            "<tr><td></caption>",
            "<tr><td></th>",
            "<tr><th></td>",
        ] {
            let page = format!(
                "{deep}<div hidden><table>{hidden}<table></table></div>LEAKED</table></div>seen"
            );
            assert_eq!(to_markdown(&page), "seen", "{depth} and {hidden:?}");
        }
        // The end of the part itself, or of the row around a cell, does leave it.
        for hidden in [
            "<caption></caption>",
            "<tr><td></td>",
            "<tr><th></th>",
            "<tr><td></tr>",
            "<tbody><tr><td></tbody>",
        ] {
            let page = format!("{deep}<div hidden><table>{hidden}<table></table></div>seen");
            assert_eq!(to_markdown(&page), "seen", "{depth} and {hidden:?}");
        }
    }
}

/// What a hidden element leaves open is over with it, under and past the limit: a template ends the
/// tables in it, and the next hidden table starts with no cell open.
#[test]
fn a_hidden_element_ends_what_is_open_in_it_under_and_past_the_depth_limit() {
    // From 255 the tables of the template are past the limit.
    for hidden in [
        "<template><table></template>",
        "<template><table><caption></template>",
        "<template><table><tr><td><b></template>",
        "<template><table><template><table></template></table></template>",
        "<template><table><tr><td><table></template><div hidden><div></div>LEAKED</div>",
        "<table hidden><tr><td></table><table hidden><table></table>",
        // The end of a template that is not open ends nothing.
        "<div hidden><table></template>LEAKED</table></template>LEAKED</div>",
        "<template><table><template></template>LEAKED</template>",
    ] {
        for depth in [0, 252, 253, 254, 255, 256] {
            let page = format!("{}{hidden}seen", "<div>".repeat(depth));
            assert_eq!(to_markdown(&page), "seen", "{depth} and {hidden:?}");
        }
    }
}

/// Code is held until its element ends, and grows where it is written: both stop at the limit,
/// not after it.
#[test]
fn the_limit_holds_while_code_is_collected_and_written() {
    let nested = "<blockquote><ul><li>".repeat(6);
    for page in [
        format!("<pre>{}", "x ".repeat(20_000)),
        format!("<code>{}", "x<br>".repeat(20_000)),
        format!("{nested}<pre>{}</pre>", "x\n".repeat(400)),
        format!("<pre>{}</pre>", "`".repeat(600)),
        format!("<code>{}</code>", "`".repeat(600)),
    ] {
        let mut converter = super::Converter::new(&page, 1000);
        assert!(!converter.read(), "{}", &page[..40]);
        // At most the prefix of one line past it.
        assert!(converter.held() <= 1100, "{} held", converter.held());
    }
}

/// Inputs that would make a tree builder slow or make it run out of stack.
#[test]
fn hostile_pages_cost_what_their_length_costs() {
    let repeated = [
        "<div>",
        "<p>x",
        "<span>x",
        "<b><p>x",
        "<ul><li>x",
        "<blockquote>x<br>",
        "<table><tr><td>x",
        "<a href=/x><p>y",
        "<pre>\n",
        "<div hidden>x",
        "</nothing>",
        "<a ",
        "<a x=\"",
        "<!--",
        "<script>",
        "&#999999999999;",
        "<",
        "`<code>`",
    ];
    for part in repeated {
        let html = part.repeat(20_000);
        let markdown = to_markdown(&html);
        assert!(
            markdown.len() <= 16 * html.len() + 64,
            "{part:?} gave {} bytes of {}",
            markdown.len(),
            html.len()
        );
    }
    let long_address = format!(
        "<a href=\"/{}\">{}",
        "a".repeat(2000),
        "<p>x".repeat(20_000)
    );
    assert!(to_markdown(&long_address).len() < 2 * long_address.len());
}

fn fragment() -> impl Strategy<Value = String> {
    const PARTS: &[&str] = &[
        "<p>",
        "</p>",
        "<div hidden>",
        "</div>",
        "<h2>",
        "</h2>",
        "<ul>",
        "<ol>",
        "<li>",
        "</li>",
        "</ul>",
        "</ol>",
        "<table>",
        "<tr>",
        "<td>",
        "<th>",
        "</td>",
        "</tr>",
        "</table>",
        "<pre>",
        "</pre>",
        "<code>",
        "</code>",
        "<a href=\"/x y\">",
        "<a href=#>",
        "</a>",
        "<b>",
        "</b>",
        "<i>",
        "<blockquote>",
        "</blockquote>",
        "<br>",
        "<hr>",
        "<!--",
        "-->",
        "<script>",
        "</script>",
        "<svg>",
        "</svg>",
        "<dl>",
        "<dt>",
        "<dd>",
        "<tbody>",
        "<img alt=",
        "<",
        ">",
        "</",
        "/>",
        "=",
        "\"",
        "'",
        "&",
        "&amp",
        "&#",
        "&#x80;",
        "`",
        "|",
        "#",
        " ",
        "\n",
        "word",
        "¶",
        "é",
        "\u{a0}",
        "\u{feff}",
    ];
    prop_oneof![
        4 => proptest::sample::select(PARTS).prop_map(str::to_owned),
        1 => any::<char>().prop_map(String::from),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn no_input_makes_it_fail_or_grow_without_bound(
        parts in proptest::collection::vec(fragment(), 0..150)
    ) {
        let html = parts.concat();
        let markdown = to_markdown(&html);
        // A line of code inside lists and quotes carries their indent: the most one byte gives.
        prop_assert!(markdown.len() <= 48 * html.len() + 64, "{html:?} gave {markdown:?}");
        prop_assert_eq!(to_markdown(&html), markdown);
    }
}

/// Whole pages as sites write them, so that a change of what a page gives is seen here.
#[test]
fn whole_ordinary_pages_give_this_markdown() {
    let documentation = r##"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Install - Docs</title>
  <link rel="stylesheet" href="/s.css">
  <script>var x = "<p>no</p>";</script>
</head>
<body>
<header><a href="/">Docs</a></header>
<nav>
  <ul>
    <li><a href="/start">Start</a></li>
    <li><a href="/install">Install</a>
      <ul>
        <li><a href="/install/linux">Linux</a></li>
        <li><a href="/install/mac">macOS</a></li>
      </ul>
    </li>
  </ul>
</nav>
<main>
  <h1>Install <a class="headerlink" href="#install">¶</a></h1>
  <p>Get the <strong>latest</strong> release from <a href="https://example.com/releases">the releases page</a>, then run:</p>
  <pre><code class="language-sh">curl -LO https://example.com/tool.tar.gz
tar xf tool.tar.gz
</code></pre>
  <table>
    <thead><tr><th>System</th><th>File</th></tr></thead>
    <tbody>
      <tr><td>Linux</td><td><code>tool.tar.gz</code></td></tr>
      <tr><td>macOS</td><td><code>tool.pkg</code></td></tr>
    </tbody>
  </table>
  <p><img src="/flow.png" alt="flow"></p>
  <ol>
    <li>Unpack the file.</li>
    <li>Move it:
      <ul><li>to <code>/usr/local/bin</code></li></ul>
    </li>
  </ol>
</main>
<footer><p>&copy; 2026 Example</p></footer>
</body>
</html>
"##;
    check(
        documentation,
        r#"[Docs](/)

- [Start](/start)
- [Install](/install)
  - [Linux](/install/linux)
  - [macOS](/install/mac)

# Install

Get the **latest** release from [the releases page](https://example.com/releases), then run:

```sh
curl -LO https://example.com/tool.tar.gz
tar xf tool.tar.gz
```

| System | File |
| --- | --- |
| Linux | `tool.tar.gz` |
| macOS | `tool.pkg` |

1. Unpack the file.
2. Move it:
   - to `/usr/local/bin`

© 2026 Example"#,
    );

    let post = r##"<!doctype html>
<html><head><title>Notes</title><style>.x{}</style></head>
<body>
<article>
  <header>
    <h1><a href="#top">#</a>Release notes</h1>
    <p>By <em>Ana</em> on <time datetime="2026-12-29">29 December</time></p>
  </header>
  <p>We shipped three things:<br>speed, safety and docs.</p>
  <blockquote>
    <p>It just works.</p>
    <p>A reader</p>
  </blockquote>
  <h2>What changed</h2>
  <ul>
    <li><p>Faster reads.</p></li>
    <li><p>Safer links, see <a href="/safety?x=1&amp;y=2#top">why</a>.</p></li>
  </ul>
  <p><button>Share</button><button>Follow</button></p>
  <div hidden><p>Draft text</p></div>
  <hr>
  <p>Comments are closed.</p>
</article>
<script>track();</script>
</body></html>
"##;
    check(
        post,
        "# Release notes\n\nBy *Ana* on 29 December\n\nWe shipped three things:\n\
         speed, safety and docs.\n\n> It just works.\n>\n> A reader\n\n## What changed\n\n\
         - Faster reads.\n- Safer links, see [why](/safety?x=1&y=2#top).\n\nShare Follow\n\n\
         ---\n\nComments are closed.",
    );

    let xhtml = r##"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Strict//EN" "http://www.w3.org/TR/xhtml1/DTD/xhtml1-strict.dtd">
<html xmlns="http://www.w3.org/1999/xhtml">
<head><title/><script type="text/javascript" src="a.js"/></head>
<body>
<h1>Prices</h1>
<div class="empty"/>
<p>All in <abbr title="euro">EUR</abbr>.<br/>Updated weekly.</p>
<table>
<tr><th>Plan</th><th>Price</th></tr>
<tr><td>Free</td><td/></tr>
<tr><td>Team</td><td>12</td></tr>
</table>
<p><img src="x.png" alt=""/>Contact <a href="mailto:sales@example.com">sales</a></p>
</body>
</html>
"##;
    check(
        xhtml,
        "# Prices\n\nAll in EUR.\nUpdated weekly.\n\n| Plan | Price |\n| --- | --- |\n\
         | Free | |\n| Team | 12 |\n\nContact [sales](mailto:sales@example.com)",
    );
}
