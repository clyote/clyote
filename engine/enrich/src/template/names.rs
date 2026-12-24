//! The names a template looks up in its context. What of a row a stage says it sends, and what of
//! the row a template is given, both come from here: a column this walk missed would be a name the
//! render does not have, never one sent without being said.
//!
//! MiniJinja's own `undeclared_variables` does not serve: it leaves out what a slice is taken of,
//! the right side of `{% set x = x[:3] %}` and the filter of a block.

use std::collections::HashSet;

use minijinja::machinery::ast::{CallArg, Expr, Stmt};

#[derive(Default)]
struct Walk<'s> {
    found: HashSet<String>,
    /// The names the template has bound so far, in each open scope.
    bound: Vec<HashSet<&'s str>>,
}

/// The names `template` looks up and has not bound itself, each with the attribute written right
/// after it, as in `input.body`.
pub(super) fn looked_up(template: &Stmt<'_>) -> HashSet<String> {
    let mut walk = Walk::default();
    walk.scoped(|walk| walk.statement(template));
    walk.found
}

impl<'s> Walk<'s> {
    fn look_up(&mut self, name: &str, attribute: Option<&str>) {
        if !self.bound.iter().any(|scope| scope.contains(name)) {
            self.found.insert(match attribute {
                Some(attribute) => format!("{name}.{attribute}"),
                None => name.to_owned(),
            });
        }
    }

    fn scoped(&mut self, inside: impl FnOnce(&mut Self)) {
        self.bound.push(HashSet::new());
        inside(self);
        self.bound.pop();
    }

    fn name(&mut self, name: &'s str) {
        if let Some(scope) = self.bound.last_mut() {
            scope.insert(name);
        }
    }

    /// What `set`, `for` and `with` assign to.
    fn bind(&mut self, target: &Expr<'s>) {
        match target {
            Expr::Var(var) => self.name(var.id),
            Expr::List(list) => list.items.iter().for_each(|item| self.bind(item)),
            Expr::Tuple(tuple) => tuple.items.iter().for_each(|item| self.bind(item)),
            // `set ns.x` looks the namespace up.
            other => self.expression(other),
        }
    }

    fn body(&mut self, statements: &[Stmt<'s>]) {
        self.scoped(|walk| walk.statements(statements));
    }

    fn statements(&mut self, statements: &[Stmt<'s>]) {
        for statement in statements {
            self.statement(statement);
        }
    }

    /// The engine is built without macros, includes and loop controls, so it has no statement of
    /// theirs.
    fn statement(&mut self, statement: &Stmt<'s>) {
        match statement {
            Stmt::Template(template) => self.statements(&template.children),
            Stmt::EmitExpr(emit) => self.expression(&emit.expr),
            Stmt::EmitRaw(_) => {}
            Stmt::ForLoop(each) => {
                self.expression(&each.iter);
                self.scoped(|walk| {
                    walk.name("loop");
                    walk.bind(&each.target);
                    if let Some(filter) = &each.filter_expr {
                        walk.expression(filter);
                    }
                    walk.statements(&each.body);
                });
                self.body(&each.else_body);
            }
            Stmt::IfCond(condition) => {
                self.expression(&condition.expr);
                self.body(&condition.true_body);
                self.body(&condition.false_body);
            }
            Stmt::WithBlock(with) => self.scoped(|walk| {
                for (target, value) in &with.assignments {
                    walk.expression(value);
                    walk.bind(target);
                }
                walk.statements(&with.body);
            }),
            // The value is read before the name is bound, so `set x = x` reads the row's `x`.
            Stmt::Set(set) => {
                self.expression(&set.expr);
                self.bind(&set.target);
            }
            Stmt::SetBlock(set) => {
                self.body(&set.body);
                if let Some(filter) = &set.filter {
                    self.expression(filter);
                }
                self.bind(&set.target);
            }
            Stmt::AutoEscape(escape) => {
                self.expression(&escape.enabled);
                self.body(&escape.body);
            }
            Stmt::FilterBlock(block) => {
                self.expression(&block.filter);
                self.body(&block.body);
            }
            Stmt::Do(run) => {
                self.expression(&run.call.expr);
                self.arguments(&run.call.args);
            }
        }
    }

    fn arguments(&mut self, arguments: &[CallArg<'s>]) {
        for argument in arguments {
            match argument {
                CallArg::Pos(value)
                | CallArg::Kwarg(_, value)
                | CallArg::PosSplat(value)
                | CallArg::KwargSplat(value) => self.expression(value),
            }
        }
    }

    fn all<'a>(&mut self, expressions: impl IntoIterator<Item = &'a Expr<'s>>)
    where
        's: 'a,
    {
        for expression in expressions {
            self.expression(expression);
        }
    }

    fn expression(&mut self, expression: &Expr<'s>) {
        match expression {
            Expr::Var(var) => self.look_up(var.id, None),
            Expr::Const(_) => {}
            Expr::Slice(slice) => {
                self.expression(&slice.expr);
                self.all(
                    [&slice.start, &slice.stop, &slice.step]
                        .into_iter()
                        .flatten(),
                );
            }
            Expr::UnaryOp(unary) => self.expression(&unary.expr),
            Expr::BinOp(binary) => self.all([&binary.left, &binary.right]),
            Expr::Compare(compare) => {
                self.expression(&compare.expr);
                self.all(compare.ops.iter().map(|op| &op.expr));
            }
            Expr::IfExpr(choice) => {
                self.all([&choice.test_expr, &choice.true_expr]);
                self.all(&choice.false_expr);
            }
            Expr::Filter(filter) => {
                self.all(&filter.expr);
                self.arguments(&filter.args);
            }
            Expr::Test(test) => {
                self.expression(&test.expr);
                self.arguments(&test.args);
            }
            Expr::GetAttr(get) => match &get.expr {
                Expr::Var(var) => self.look_up(var.id, Some(get.name)),
                other => self.expression(other),
            },
            Expr::GetItem(get) => self.all([&get.expr, &get.subscript_expr]),
            Expr::Call(call) => {
                self.expression(&call.expr);
                self.arguments(&call.args);
            }
            Expr::List(list) => self.all(&list.items),
            Expr::Tuple(tuple) => self.all(&tuple.items),
            Expr::Map(map) => self.all(map.keys.iter().chain(&map.values)),
        }
    }
}
