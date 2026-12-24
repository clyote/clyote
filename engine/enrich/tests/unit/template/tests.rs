use super::*;
use serde_json::json;

use crate::prompt;

const ENDLESS: &str =
    "{% for a in range(10000) %}{% for b in range(10000) %}x{% endfor %}{% endfor %}";

#[test]
fn a_nested_loop_ends_in_the_limit_error_of_the_item() {
    assert_eq!(render(ENDLESS, Value::from(())), Err(Failure::Limit));
    let error = prompt::render(ENDLESS, &json!({"text": "private words"})).unwrap_err();
    assert_eq!(error.code, "ENR-PROMPT-LIMIT");
    assert!(!error.retryable);
}

#[test]
fn a_normal_prompt_gives_the_same_text() {
    let template = "Call of {{ input.agent | upper }}.\n\
        {% for turn in input.turns %}- {{ turn.speaker }}: {{ turn.text }}\n{% endfor %}\
        {% if metadata %}{{ metadata }}{% endif %} {{ input.tags | join(\", \") }}\n";
    let context = json!({
        "input": {
            "agent": "a1",
            "turns": [{"speaker": "agent", "text": "Hello"}, {"speaker": "caller", "text": "Hi"}],
            "tags": ["billing", "late"],
        },
        "metadata": "inbound",
    });
    assert_eq!(
        prompt::render(template, &context).unwrap(),
        "Call of A1.\n- agent: Hello\n- caller: Hi\ninbound billing, late"
    );
}

#[test]
fn a_large_document_is_rendered_whole() {
    let document = "word ".repeat(2 * 1024 * 1024);
    let text = prompt::render("Read:\n{{ document }}", &json!({"document": document})).unwrap();
    assert_eq!(text.len(), "Read:\n".len() + document.len());
}

#[test]
fn a_text_over_the_output_limit_is_refused() {
    let context = minijinja::context! { block => "x".repeat(1024 * 1024) };
    assert_eq!(
        render("{% for i in range(65) %}{{ block }}{% endfor %}", context),
        Err(Failure::Limit)
    );
}

#[test]
fn a_template_over_the_source_limit_is_refused() {
    let source = "x".repeat(MAX_SOURCE_BYTES + 1);
    assert_eq!(check(&source), Err(Failure::Limit));
    assert_eq!(render(&source, Value::from(())), Err(Failure::Limit));
    assert!(variables(&source).is_empty());
    assert!(check(&source[..MAX_SOURCE_BYTES]).is_ok());
}

#[test]
fn a_name_that_is_not_there_stays_an_invalid_request() {
    let error = prompt::render("{{ missing }}", &json!({})).unwrap_err();
    assert_eq!(error.code, "invalid_request");
}

/// Thirty turns of a loop that doubles a text would build a gigabyte, in a few hundred steps.
const DOUBLING: &str = "{% set ns = namespace(s=\"0123456789abcdef\") %}\
    {% for i in range(40) %}{% set ns.s = ns.s ~ ns.s %}{% endfor %}{{ ns.s | length }}";

#[test]
fn a_text_doubled_by_concatenation_is_refused() {
    assert_eq!(render(DOUBLING, Value::from(())), Err(Failure::Limit));
    let error = prompt::render(DOUBLING, &json!({})).unwrap_err();
    assert_eq!(error.code, "ENR-PROMPT-LIMIT");
}

/// Every way a template has to make a value larger than what it takes.
#[test]
fn a_value_over_its_limit_is_refused() {
    let context = minijinja::context! {
        block => "x".repeat(1024 * 1024),
        many => "a".repeat(64 * 1024),
    };
    let loops = |step: &str| {
        format!(
            "{{% set ns = namespace(s=block, l=[block]) %}}\
             {{% for i in range(40) %}}{step}{{% endfor %}}done"
        )
    };
    for template in [
        loops("{% set ns.s = ns.s + ns.s %}"),
        loops("{% set ns.s = ns.s ~ \"-\" ~ ns.s %}"),
        loops("{% set ns.l = ns.l + ns.l %}"),
        loops("{% set ns.l = ns.l * 2 %}{% set ns.s = ns.l | join %}"),
        loops("{% set ns.s = ns.s | replace(\"x\", \"xx\") %}"),
        loops("{% set ns.s = [ns.s, ns.s] | join(d=\"\") %}"),
        loops("{% set big %}{{ ns.s }}{{ ns.s }}{% endset %}{% set ns.s = big %}"),
        loops("{% set ns.l = [ns.l, ns.l] %}{% set ns.s = ns.l | string %}"),
        "{{ block * 1000 }}".to_owned(),
        "{% set wide = \"a\" * 100000000 %}{% set wider = wide ~ wide %}".to_owned(),
        "{{ many | replace(\"a\", block) }}".to_owned(),
        "{{ many | list | join(block) }}".to_owned(),
        "{{ many | indent(1000000000) }}".to_owned(),
        "{{ \"%1000000000s\" | format(1) }}".to_owned(),
        "{{ \"%*s\" | format(1000000000, 1) }}".to_owned(),
        "{{ [1] | batch(1000000000, 0) | list }}".to_owned(),
        "{{ [1] | slice(1000000000) | list }}".to_owned(),
        "{{ [1] | tojson(indent=1000000000) }}".to_owned(),
    ] {
        let context = context.clone();
        assert_eq!(
            render(&template, context),
            Err(Failure::Limit),
            "{template}"
        );
    }
}

/// Each value stays small enough; all of them together do not. A list would keep them.
#[test]
fn what_one_render_builds_in_all_is_limited() {
    let template = "{% for i in range(10000) %}{% set x = \"x\" * 8000000 %}{% endfor %}";
    assert_eq!(render(template, Value::from(())), Err(Failure::Limit));
}

/// What the measures are put around.
#[test]
fn the_rewrite_keeps_the_template() {
    for (source, rewritten) in [
        ("{{ a ~ b ~ c }}", "{{  __bounded_cat(a , b , c) }}"),
        (
            "{{ (a+b)*c }}",
            "{{  __bounded_mul(( __bounded_add(a,b)),c) }}",
        ),
        (
            "{{ a.b[1:].c }}{{- d }}",
            "{{  __bounded_slice((a.b[1:])).c }}{{- d }}",
        ),
        (
            "{% set k %}{% for t in (turns) if t %}- {{- t }}{% endfor %}{% endset %}",
            "{% set k %}{% for t in  __bounded_turns(((turns)), 1) if t %}- \
             {{-  __bounded_emit((t)) }}{% endfor %}{% endset %}",
        ),
        ("plain + text ~ {# a + b #}", "plain + text ~ {# a + b #}"),
    ] {
        assert_eq!(bounded::rewrite(source).unwrap(), rewritten, "{source}");
    }
}

/// Plain text inside a `set` block is kept by the template, not written out.
#[test]
fn text_kept_by_a_loop_is_counted() {
    // 10000 turns of this pass the 2 GiB of a render, and the template stays under its limit.
    let text = "y".repeat(220 * 1024);
    let template = format!(
        "{{% set kept %}}{{% for a in range(10000) %}}{{% for b in range(10000) %}}{text}\
         {{% endfor %}}{{% endfor %}}{{% endset %}}"
    );
    assert_eq!(render(&template, Value::from(())), Err(Failure::Limit));
}

/// What [`render`] gives for a prompt is what MiniJinja gives with no measure at all.
#[test]
fn the_measures_change_nothing_of_a_normal_prompt() {
    let context = prompt::template_value(&json!({
        "name": "Sam",
        "count": 3,
        "text": "  one two three  ",
        "turns": [
            {"speaker": "agent", "text": "Hello", "seconds": 2},
            {"speaker": "caller", "text": "Hi <there>", "seconds": 3},
        ],
        "tags": ["billing", "late", "billing"],
        "tree": [{"name": "a", "children": [{"name": "b", "children": []}]}],
        "nothing": null,
    }));
    for template in [
        "{{ \"Call of \" ~ name ~ \": \" ~ count }}",
        "{{ count + 1 }} {{ count * 2 + count }} {{ (count + 1) * (count - 1) }} {{ -count + 2 }}",
        "{{ 2 * 3 ** 2 }} {{ 1.5 + count }} {{ \"ab\" * 3 }} {{ [1] + [2] * 2 }}",
        "{{ (name ~ \"+\") ~ \"*~\" }} {{ name ~ (\"(\" ~ count ~ \")\") }} {{ ((name)~(count)) }}",
        "{%if count+1>3%}{{name~\"!\"}}{%elif count*2 > 1%}b{%else%}c{%endif%}",
        "{{- name ~ \"a\" -}}  \n  {{- count + 1 }}\n",
        "{% set ns = namespace(all=\"\", seconds=0) %}\
         {% for t in turns %}{% set ns.all = ns.all ~ t.speaker ~ \": \" ~ t.text ~ \"\\n\" %}\
         {% set ns.seconds = ns.seconds + t.seconds %}{% endfor %}{{ ns.all }}{{ ns.seconds }}",
        "{% set block %}{% for t in turns %}- {{ t.text }}\n{% endfor %}{% endset %}{{ block | trim }}",
        "{% set x | upper %}a {{ name }} b{% endset %}{{ x }}{% filter replace(\"a\", \"o\") %}banana {{ name }}{% endfilter %}",
        "{% for t in turns if t.speaker != \"x\" %}{{ loop.index }}/{{ loop.length }} {{ t.text }};{% endfor %}",
        "{% for n in tree recursive %}{{ n.name }}({{ loop(n.children) }}){% endfor %}",
        "{% for n in tree recursive %}[{% set inner = loop(n.children,) %}{{ n.name ~ inner }}]{% endfor %}",
        "{% for n in tree recursive %}{{ n.name }}{{ loop(n.children) | upper }}.{% endfor %}",
        "{% for c in name[1:] %}{% set k %}<{{ c }}>{% endset %}{{ k }}{% else %}none{% endfor %}",
        "{% for t in (turns) %}x{% set y %}y{% endset %}{{ y }}{% endfor %}",
        "{% for a, b in [(1, 2), (3, 4)] %}{% set z %}{{ a }}:{{ b }} {% endset %}{{ z }}{% endfor %}",
        "{{ name[1:] }} {{ turns[0].text[:2] ~ \"|\" }} {{ tags[1:][0] }} {{ (name ~ name)[::2] }} {{ [1, 2, 3][1:] }}",
        "{{ turns[1:] | map(attribute=\"text\") | join(\", \") }} {{ text[2:5] | upper }}",
        "{{ text | trim | title }} {{ tags | unique | sort | join(d=\"/\") }} {{ tags | map(\"upper\") | list }}",
        "{{ turns | selectattr(\"speaker\", \"equalto\", \"agent\") | map(attribute=\"seconds\") | sum }}",
        "{{ turns | rejectattr(\"seconds\", \"==\", 2) | list | length }} {{ tags | batch(2, \"-\") | list }}",
        "{{ turns | tojson }} {{ turns[0] | tojson(indent=2) }} {{ tags | pprint }} {{ turns[1].text | e }}",
        "{{ \"%s has %03d\" | format(name, count) }} {{ name | indent(2, true) }} {{ text | split | reverse | list }}",
        "{% for g in turns | groupby(\"speaker\") %}{{ g.grouper }}={{ g.list | length }} {% endfor %}",
        "{{ {\"b\": 1, \"a\": count + 1} | dictsort }} {{ dict(k=name) | items | list }}",
        "{{ \"a\" if false }}{{ missing is defined }} {{ nothing | default(\"-\", true) }} {{ name ~ nothing }}",
        "{% autoescape true %}{{ turns[1].text ~ \"&\" }}{{ turns[1].text | safe ~ \"<\" }}{% endautoescape %}",
        "{% with total = count * 10 %}{{ total + 1 }}{% endwith %}{% raw %}{{ a ~ b }}{% endraw %}{# a + b #}",
        "{{ \"Call \" \"of \" ~ name }} {{ range(3) | list + [count] }}",
    ] {
        let mut plain = Environment::new();
        plain.set_undefined_behavior(UndefinedBehavior::Strict);
        let expected = plain
            .template_from_str(template)
            .and_then(|parsed| parsed.render(context.clone()));
        let expected = expected.map_err(Failure::from);
        assert_eq!(render(template, context.clone()), expected, "{template}");
        assert!(expected.is_ok(), "{template}: {expected:?}");
    }
}

/// A prompt that fails without a measure fails in the same way with it.
#[test]
fn an_error_stays_the_error_it_was() {
    for template in [
        "{{ missing ~ \"x\" }}",
        "{{ missing + 1 }}",
        "{{ missing[1:] }}",
        "{{ missing | upper }}",
        "{% set k %}{{ missing }}{% endset %}",
        "{{ 1 + \"a\" }}",
        "{% if %}",
    ] {
        let mut plain = Environment::new();
        plain.set_undefined_behavior(UndefinedBehavior::Strict);
        let expected = plain
            .template_from_str(template)
            .and_then(|parsed| parsed.render(()))
            .map_err(|error| Failure::Template(error.kind()));
        assert_eq!(render(template, Value::from(())), expected, "{template}");
        assert!(expected.is_err(), "{template}");
    }
}

/// A long chain is one call, not a call inside a call for each term.
#[test]
fn a_long_chain_of_one_operator_renders() {
    let chain = vec!["\"a\""; 500].join(" ~ ");
    let sum = vec!["n"; 500].join(" + ");
    let context = minijinja::context! { n => 2 };
    assert_eq!(
        render(&format!("{{{{ {chain} }}}} {{{{ {sum} }}}}"), context).unwrap(),
        format!("{} 1000", "a".repeat(500))
    );
}

#[test]
fn the_names_of_the_measures_are_not_names_of_a_template() {
    let names = variables("{{ input.a ~ input.b }}{% set x %}{{ metadata + 1 }}{% endset %}");
    let expected: HashSet<String> = ["input.a", "input.b", "metadata"].map(str::to_owned).into();
    assert_eq!(names, expected);
    assert!(check("{{ __bounded_emit(1) }}").is_err());
}
