use super::*;
use sqlparser::tokenizer::{Location, Token, TokenWithSpan};
use std::collections::HashMap;

pub(super) struct Decoder {
    anonymous: usize,
    numbered: HashSet<usize>,
    anonymous_positions: HashMap<Location, usize>,
}

impl Decoder {
    pub(super) fn new(tokens: &[TokenWithSpan]) -> Self {
        // AST traversal can reorder OFFSET/LIMIT. Source locations preserve
        // anonymous parameter indices in the user's original SQL order.
        let anonymous_positions = tokens
            .iter()
            .filter(|t| matches!(&t.token, Token::Placeholder(p) if p == "?"))
            .enumerate()
            .map(|(index, token)| (token.span.start, index))
            .collect();
        Self {
            anonymous: 0,
            numbered: HashSet::new(),
            anonymous_positions,
        }
    }
    pub(super) fn finish(self, statement: Statement) -> Result<PreparedQuery, ExecutionError> {
        if self.numbered.iter().copied().max().unwrap_or(0) != self.numbered.len() {
            return Err(ExecutionError::InvalidParameters(
                "numbered parameters must be contiguous from $1".into(),
            ));
        }
        Ok(PreparedQuery {
            statement,
            parameter_count: self.anonymous + self.numbered.len(),
        })
    }

    pub(super) fn statement(
        &mut self,
        statement: sql::Statement,
    ) -> Result<Statement, ExecutionError> {
        match statement {
            sql::Statement::Query(q) => Ok(Statement::Select(self.select(*q)?)),
            sql::Statement::Insert(i) => self.insert(i),
            sql::Statement::Update(u) => {
                require(
                    u.optimizer_hints.is_empty()
                        && u.on_cluster.is_none()
                        && u.from.is_none()
                        && u.returning.is_none()
                        && u.output.is_none()
                        && u.or.is_none()
                        && u.order_by.is_empty()
                        && u.limit.is_none()
                        && u.settings.is_none(),
                    "UPDATE extensions",
                )?;
                let relation = relation(u.table)?;
                let mut assignments = Vec::new();
                for a in u.assignments {
                    let sql::AssignmentTarget::ColumnName(column) = a.target else {
                        return Err(unsupported("tuple assignments"));
                    };
                    assignments.push((name(&column)?, self.expr(a.value)?));
                }
                require(!assignments.is_empty(), "empty UPDATE assignments")?;
                distinct(
                    &assignments
                        .iter()
                        .map(|(n, _)| n.clone())
                        .collect::<Vec<_>>(),
                )?;
                Ok(Statement::Update {
                    relation,
                    assignments,
                    selection: self.optional(u.selection)?,
                })
            }
            sql::Statement::Delete(d) => {
                require(
                    d.optimizer_hints.is_empty()
                        && d.tables.is_empty()
                        && d.on_cluster.is_none()
                        && d.using.is_none()
                        && d.returning.is_none()
                        && d.output.is_none()
                        && d.order_by.is_empty()
                        && d.limit.is_none()
                        && d.settings.is_none(),
                    "DELETE extensions",
                )?;
                let sql::FromTable::WithFromKeyword(mut from) = d.from else {
                    return Err(unsupported("DELETE without FROM"));
                };
                require(from.len() == 1, "multi-table DELETE")?;
                Ok(Statement::Delete {
                    relation: relation(from.remove(0))?,
                    selection: self.optional(d.selection)?,
                })
            }
            sql::Statement::CreateTable(t) => create_table(t),
            sql::Statement::CreateIndex(i) => create_index(i),
            sql::Statement::Drop {
                object_type,
                if_exists,
                names,
                cascade,
                restrict: _,
                purge,
                temporary,
                table,
            } => {
                require(
                    !cascade && !purge && !temporary && table.is_none() && names.len() == 1,
                    "only single-object restricted drops are supported",
                )?;
                let kind = match object_type {
                    sql::ObjectType::Table => ObjectKind::Table,
                    sql::ObjectType::Index => ObjectKind::Index,
                    sql::ObjectType::View => ObjectKind::View,
                    _ => return Err(unsupported("DROP object type")),
                };
                Ok(Statement::Drop {
                    kind,
                    name: name(&names[0])?,
                    if_exists,
                })
            }
            sql::Statement::AlterTable(t) => {
                require(
                    !t.if_exists
                        && !t.only
                        && t.location.is_none()
                        && t.on_cluster.is_none()
                        && t.table_type.is_none()
                        && t.operations.len() == 1,
                    "ALTER TABLE extensions",
                )?;
                let table = name(&t.name)?;
                match &t.operations[0] {
                    sql::AlterTableOperation::RenameTable {
                        table_name: sql::RenameTableNameKind::To(n),
                    } => Ok(Statement::RenameTable {
                        table,
                        name: name(n)?,
                    }),
                    sql::AlterTableOperation::RenameColumn {
                        old_column_name,
                        new_column_name,
                    } => Ok(Statement::RenameColumn {
                        table,
                        column: identifier(old_column_name)?,
                        name: identifier(new_column_name)?,
                    }),
                    _ => Err(unsupported("only table and column renames are supported")),
                }
            }
            _ => Err(unsupported("SQL statement kind")),
        }
    }

    fn select(&mut self, q: sql::Query) -> Result<Select, ExecutionError> {
        require(
            q.with.is_none()
                && q.fetch.is_none()
                && q.locks.is_empty()
                && q.for_clause.is_none()
                && q.settings.is_none()
                && q.format_clause.is_none()
                && q.pipe_operators.is_empty(),
            "query extensions (WITH, FETCH, locking, settings, or pipes)",
        )?;
        let sql::SetExpr::Select(s) = *q.body else {
            return Err(unsupported("set operations and nested queries"));
        };
        require(
            s.optimizer_hints.is_empty()
                && s.distinct.is_none()
                && s.select_modifiers.is_none()
                && s.top.is_none()
                && s.exclude.is_none()
                && s.into.is_none()
                && s.lateral_views.is_empty()
                && s.prewhere.is_none()
                && s.connect_by.is_empty()
                && matches!(&s.group_by, sql::GroupByExpr::Expressions(e, m) if e.is_empty() && m.is_empty())
                && s.cluster_by.is_empty()
                && s.distribute_by.is_empty()
                && s.sort_by.is_empty()
                && s.having.is_none()
                && s.named_window.is_empty()
                && s.qualify.is_none()
                && s.value_table_mode.is_none()
                && s.flavor == sql::SelectFlavor::Standard,
            "SELECT modifiers, grouping, and windows",
        )?;
        let mut from = s.from;
        require(from.len() <= 1, "multiple FROM relations")?;
        let relation = from.pop().map(relation).transpose()?;
        let projection = s
            .projection
            .into_iter()
            .map(|p| match p {
                sql::SelectItem::UnnamedExpr(e) => Ok(Projection::Expression {
                    expr: self.expr(e)?,
                    alias: None,
                }),
                sql::SelectItem::ExprWithAlias { expr, alias } => Ok(Projection::Expression {
                    expr: self.expr(expr)?,
                    alias: Some(identifier(&alias)?),
                }),
                sql::SelectItem::Wildcard(options) => {
                    require(
                        options == sql::WildcardAdditionalOptions::default(),
                        "wildcard modifiers",
                    )?;
                    Ok(Projection::Wildcard(None))
                }
                sql::SelectItem::QualifiedWildcard(
                    sql::SelectItemQualifiedWildcardKind::ObjectName(n),
                    options,
                ) => {
                    require(
                        options == sql::WildcardAdditionalOptions::default(),
                        "wildcard modifiers",
                    )?;
                    Ok(Projection::Wildcard(Some(name(&n)?)))
                }
                _ => Err(unsupported("projection")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        if relation.is_none()
            && projection
                .iter()
                .any(|p| matches!(p, Projection::Wildcard(_)))
        {
            return Err(invalid("wildcard requires a FROM relation"));
        }
        let selection = self.optional(s.selection)?;
        let mut order_by = Vec::new();
        if let Some(order) = q.order_by {
            require(order.interpolate.is_none(), "ORDER BY INTERPOLATE")?;
            let sql::OrderByKind::Expressions(expressions) = order.kind else {
                return Err(unsupported("ORDER BY ALL"));
            };
            for o in expressions {
                require(o.with_fill.is_none(), "ORDER BY WITH FILL")?;
                let expr = self.expr(o.expr)?;
                require(
                    !matches!(&expr, Expression::Literal(Value::Int(_) | Value::Float(_))),
                    "ORDER BY ordinal positions",
                )?;
                let ascending = match o.options.sort {
                    None | Some(sql::OrderBySort::Asc) => true,
                    Some(sql::OrderBySort::Desc) => false,
                    _ => return Err(unsupported("ORDER BY USING")),
                };
                order_by.push(Ordering {
                    expr,
                    ascending,
                    nulls_first: o.options.nulls_first,
                });
            }
        }
        let (limit, offset) = match q.limit_clause {
            None => (None, None),
            Some(sql::LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            }) if limit_by.is_empty() => (
                limit.map(|e| self.row_count(e)).transpose()?,
                offset.map(|o| self.row_count(o.value)).transpose()?,
            ),
            _ => return Err(unsupported("LIMIT BY or comma LIMIT syntax")),
        };
        Ok(Select {
            relation,
            projection,
            selection,
            order_by,
            limit,
            offset,
        })
    }

    fn insert(&mut self, i: sql::Insert) -> Result<Statement, ExecutionError> {
        require(
            i.optimizer_hints.is_empty()
                && i.or.is_none()
                && !i.ignore
                && i.table_alias.is_none()
                && !i.by_name
                && !i.overwrite
                && i.assignments.is_empty()
                && i.partitioned.is_none()
                && i.after_columns.is_empty()
                && i.overriding.is_none()
                && !i.has_table_keyword
                && i.on.is_none()
                && i.returning.is_none()
                && i.output.is_none()
                && !i.replace_into
                && i.priority.is_none()
                && i.insert_alias.is_none()
                && i.settings.is_none()
                && i.format_clause.is_none()
                && i.multi_table_insert_type.is_none()
                && i.multi_table_into_clauses.is_empty()
                && i.multi_table_when_clauses.is_empty()
                && i.multi_table_else_clause.is_none(),
            "INSERT extensions",
        )?;
        let sql::TableObject::TableName(table) = i.table else {
            return Err(unsupported("INSERT target"));
        };
        let columns = i.columns.iter().map(name).collect::<Result<Vec<_>, _>>()?;
        distinct(&columns)?;
        let Some(source) = i.source else {
            return Err(unsupported("DEFAULT VALUES"));
        };
        require(
            source.with.is_none()
                && source.order_by.is_none()
                && source.limit_clause.is_none()
                && source.fetch.is_none()
                && source.locks.is_empty()
                && source.for_clause.is_none()
                && source.settings.is_none()
                && source.format_clause.is_none()
                && source.pipe_operators.is_empty(),
            "INSERT source modifiers",
        )?;
        let sql::SetExpr::Values(values) = *source.body else {
            return Err(unsupported("INSERT SELECT"));
        };
        require(!values.explicit_row, "VALUES ROW syntax")?;
        let width = values.rows.first().map_or(0, |row| row.len());
        if width == 0
            || (!columns.is_empty() && columns.len() != width)
            || values.rows.iter().any(|r| r.len() != width)
        {
            return Err(invalid(
                "VALUES rows must have consistent width matching the column list",
            ));
        }
        let rows = values
            .rows
            .into_iter()
            .map(|r| r.content.into_iter().map(|e| self.expr(e)).collect())
            .collect::<Result<_, _>>()?;
        Ok(Statement::Insert {
            table: name(&table)?,
            columns,
            rows,
        })
    }

    fn optional(&mut self, e: Option<sql::Expr>) -> Result<Option<Expression>, ExecutionError> {
        e.map(|e| self.expr(e)).transpose()
    }

    fn row_count(&mut self, e: sql::Expr) -> Result<Expression, ExecutionError> {
        let e = self.expr(e)?;
        match e {
            Expression::Literal(Value::Int(n)) if n >= 0 => Ok(e),
            Expression::Parameter(_) => Ok(e),
            _ => Err(invalid(
                "LIMIT and OFFSET require nonnegative integers or parameters",
            )),
        }
    }

    fn expr(&mut self, e: sql::Expr) -> Result<Expression, ExecutionError> {
        use Expression as E;
        Ok(match e {
            sql::Expr::Identifier(id) => E::Column {
                relation: None,
                name: identifier(&id)?,
            },
            sql::Expr::CompoundIdentifier(ids) if ids.len() == 2 => E::Column {
                relation: Some(identifier(&ids[0])?),
                name: identifier(&ids[1])?,
            },
            sql::Expr::Nested(e) => self.expr(*e)?,
            sql::Expr::Value(v) => match v.value {
                sql::Value::Null => E::Literal(Value::Null),
                sql::Value::Boolean(b) => E::Literal(Value::Boolean(b)),
                sql::Value::SingleQuotedString(s) => E::Literal(Value::String(s)),
                sql::Value::Number(n, false) => E::Literal(number(&n)?),
                sql::Value::Placeholder(p) => E::Parameter(self.parameter(&p, v.span.start)?),
                _ => return Err(unsupported("literal kind")),
            },
            sql::Expr::UnaryOp { op, expr } => {
                // Include the sign when parsing so i64::MIN is representable.
                if op == sql::UnaryOperator::Minus
                    && let sql::Expr::Value(v) = expr.as_ref()
                    && let sql::Value::Number(n, false) = &v.value
                {
                    return Ok(E::Literal(number(&format!("-{n}"))?));
                }
                let op = match op {
                    sql::UnaryOperator::Plus => UnaryOperator::Plus,
                    sql::UnaryOperator::Minus => UnaryOperator::Minus,
                    sql::UnaryOperator::Not => UnaryOperator::Not,
                    _ => return Err(unsupported("unary operator")),
                };
                E::Unary {
                    op,
                    expr: Box::new(self.expr(*expr)?),
                }
            }
            sql::Expr::BinaryOp { left, op, right } => {
                let op = match op {
                    sql::BinaryOperator::Plus => BinaryOperator::Add,
                    sql::BinaryOperator::Minus => BinaryOperator::Subtract,
                    sql::BinaryOperator::Multiply => BinaryOperator::Multiply,
                    sql::BinaryOperator::Divide => BinaryOperator::Divide,
                    sql::BinaryOperator::Modulo => BinaryOperator::Modulo,
                    sql::BinaryOperator::Eq => BinaryOperator::Equal,
                    sql::BinaryOperator::NotEq => BinaryOperator::NotEqual,
                    sql::BinaryOperator::Lt => BinaryOperator::Less,
                    sql::BinaryOperator::LtEq => BinaryOperator::LessOrEqual,
                    sql::BinaryOperator::Gt => BinaryOperator::Greater,
                    sql::BinaryOperator::GtEq => BinaryOperator::GreaterOrEqual,
                    sql::BinaryOperator::And => BinaryOperator::And,
                    sql::BinaryOperator::Or => BinaryOperator::Or,
                    _ => return Err(unsupported("binary operator")),
                };
                E::Binary {
                    left: Box::new(self.expr(*left)?),
                    op,
                    right: Box::new(self.expr(*right)?),
                }
            }
            sql::Expr::IsNull(e) => E::IsNull {
                expr: Box::new(self.expr(*e)?),
                negated: false,
            },
            sql::Expr::IsNotNull(e) => E::IsNull {
                expr: Box::new(self.expr(*e)?),
                negated: true,
            },
            _ => {
                return Err(unsupported(
                    "expression (functions, subqueries, casts, and complex predicates are deferred)",
                ));
            }
        })
    }

    fn parameter(&mut self, p: &str, location: Location) -> Result<usize, ExecutionError> {
        let error = || {
            ExecutionError::InvalidParameters(
                "use either ? or contiguous $1, $2, ... parameters; do not mix styles".into(),
            )
        };
        if p == "?" && self.numbered.is_empty() {
            self.anonymous += 1;
            return self
                .anonymous_positions
                .get(&location)
                .copied()
                .ok_or_else(error);
        }
        if self.anonymous == 0
            && let Some(digits) = p.strip_prefix('$')
        {
            if digits.starts_with('0') || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return Err(error());
            }
            let number = digits.parse::<usize>().map_err(|_| error())?;
            if number == 0 {
                return Err(error());
            }
            self.numbered.insert(number);
            return Ok(number - 1);
        }
        Err(error())
    }
}

fn number(n: &str) -> Result<Value, ExecutionError> {
    if !n.contains(['.', 'e', 'E']) {
        return n
            .parse()
            .map(Value::Int)
            .map_err(|_| invalid("integer literal exceeds signed 64-bit range"));
    }
    let value: f64 = n.parse().map_err(|_| invalid("invalid numeric literal"))?;
    if !value.is_finite() {
        return Err(invalid("non-finite numeric literal"));
    }
    Ok(Value::Float(value))
}

fn relation(table: sql::TableWithJoins) -> Result<Relation, ExecutionError> {
    require(table.joins.is_empty(), "joins")?;
    let sql::TableFactor::Table {
        name: n,
        alias,
        args,
        with_hints,
        version,
        with_ordinality,
        partitions,
        json_path,
        sample,
        index_directives,
        inheritance,
    } = table.relation
    else {
        return Err(unsupported("derived tables and table functions"));
    };
    require(
        args.is_none()
            && with_hints.is_empty()
            && version.is_none()
            && !with_ordinality
            && partitions.is_empty()
            && json_path.is_none()
            && sample.is_none()
            && index_directives.is_empty()
            && inheritance.is_none(),
        "table modifiers",
    )?;
    let alias = alias
        .map(|a| {
            require(
                a.columns.is_empty() && a.at.is_none(),
                "table alias column lists and AT aliases",
            )?;
            identifier(&a.name)
        })
        .transpose()?;
    Ok(Relation {
        name: name(&n)?,
        alias,
    })
}

fn index_columns(columns: Vec<sql::IndexColumn>) -> Result<Vec<String>, ExecutionError> {
    let mut names = Vec::new();
    for c in columns {
        require(
            c.operator_class.is_none()
                && c.column.options.sort.is_none()
                && c.column.options.nulls_first.is_none()
                && c.column.with_fill.is_none(),
            "index expressions, ordering and operator classes",
        )?;
        let sql::Expr::Identifier(id) = c.column.expr else {
            return Err(unsupported("index expressions"));
        };
        names.push(identifier(&id)?);
    }
    if names.is_empty() {
        return Err(invalid("key requires columns"));
    }
    distinct(&names)?;
    Ok(names)
}

fn primary_key(
    k: sql::PrimaryKeyConstraint,
) -> Result<(Option<String>, Vec<sql::IndexColumn>), ExecutionError> {
    require(
        k.index_name.is_none()
            && k.index_type.is_none()
            && k.include.is_empty()
            && k.index_options.is_empty()
            && k.characteristics.is_none(),
        "primary key options",
    )?;
    Ok((k.name.as_ref().map(identifier).transpose()?, k.columns))
}

fn unique_key(
    k: sql::UniqueConstraint,
) -> Result<(Option<String>, Vec<sql::IndexColumn>), ExecutionError> {
    require(
        k.index_name.is_none()
            && k.index_type.is_none()
            && k.include.is_empty()
            && k.index_options.is_empty()
            && k.characteristics.is_none()
            && matches!(k.index_type_display, sql::KeyOrIndexDisplay::None)
            && !matches!(k.nulls_distinct, sql::NullsDistinctOption::NotDistinct),
        "unique constraint options",
    )?;
    Ok((k.name.as_ref().map(identifier).transpose()?, k.columns))
}

fn create_index(i: sql::CreateIndex) -> Result<Statement, ExecutionError> {
    require(
        i.using.is_none()
            && !i.concurrently
            && !i.r#async
            && i.include.is_empty()
            && i.nulls_distinct != Some(false)
            && i.with.is_empty()
            && i.predicate.is_none()
            && i.index_options.is_empty()
            && i.alter_options.is_empty(),
        "CREATE INDEX options",
    )?;
    Ok(Statement::CreateIndex {
        name: name(
            i.name
                .as_ref()
                .ok_or_else(|| invalid("index requires a name"))?,
        )?,
        table: name(&i.table_name)?,
        columns: index_columns(i.columns)?,
        unique: i.unique,
        if_not_exists: i.if_not_exists,
    })
}

fn create_table(t: sql::CreateTable) -> Result<Statement, ExecutionError> {
    use crate::storage::schema::{ColumnSpec, CreateTable};
    let expected = sql::helpers::stmt_create_table::CreateTableBuilder::new(t.name.clone())
        .columns(t.columns.clone())
        .constraints(t.constraints.clone())
        .if_not_exists(t.if_not_exists)
        .build();
    require(t == expected, "CREATE TABLE options")?;
    if t.columns.is_empty() {
        return Err(invalid("table requires at least one column"));
    }
    // Keep optional names until all explicit names have been reserved.
    let mut keys: Vec<(Option<String>, Vec<String>, bool)> = Vec::new();
    let mut columns = Vec::new();
    let mut explicit_null = HashSet::new();
    for c in t.columns {
        let column_name = identifier(&c.name)?;
        let mut nullable = None;
        for option in c.options {
            let outer_name = option.name.as_ref().map(identifier).transpose()?;
            let value = match option.option {
                sql::ColumnOption::Null | sql::ColumnOption::NotNull => {
                    require(outer_name.is_none(), "named nullability")?;
                    matches!(option.option, sql::ColumnOption::Null)
                }
                sql::ColumnOption::PrimaryKey(k) => {
                    let (inner_name, cols) = primary_key(k)?;
                    require(cols.is_empty(), "column primary key column list")?;
                    keys.push((outer_name.or(inner_name), vec![column_name.clone()], true));
                    continue;
                }
                sql::ColumnOption::Unique(k) => {
                    let (inner_name, cols) = unique_key(k)?;
                    require(cols.is_empty(), "column unique column list")?;
                    keys.push((outer_name.or(inner_name), vec![column_name.clone()], false));
                    continue;
                }
                _ => return Err(unsupported("column constraints and defaults")),
            };
            if nullable.replace(value).is_some() {
                return Err(invalid("repeated or conflicting nullability"));
            }
        }
        if nullable == Some(true) {
            explicit_null.insert(column_name.clone());
        }
        columns.push(ColumnSpec {
            name: column_name,
            data_type: data_type(c.data_type)?,
            is_nullable: nullable.unwrap_or(true),
        });
    }
    distinct(&columns.iter().map(|c| c.name.clone()).collect::<Vec<_>>())?;
    for k in t.constraints {
        let (primary, (name, cols)) = match k {
            sql::TableConstraint::PrimaryKey(k) => (true, primary_key(k)?),
            sql::TableConstraint::Unique(k) => (false, unique_key(k)?),
            _ => {
                return Err(unsupported(
                    "table constraints other than PRIMARY KEY and UNIQUE",
                ));
            }
        };
        keys.push((name, index_columns(cols)?, primary));
    }
    if keys.iter().filter(|k| k.2).count() > 1 {
        return Err(invalid("table has multiple primary keys"));
    }
    let mut names = HashSet::new();
    for (name, _, _) in &keys {
        if let Some(name) = name
            && (name.is_empty() || !names.insert(name.clone()))
        {
            return Err(invalid("empty or duplicate constraint name"));
        }
    }
    let mut constraints = Vec::new();
    for (index, (name, cols, primary)) in keys.into_iter().enumerate() {
        distinct(&cols)?;
        for name in &cols {
            let c = columns
                .iter_mut()
                .find(|c| c.name == *name)
                .ok_or_else(|| invalid(format!("unknown key column: {name}")))?;
            if primary {
                if explicit_null.contains(name) {
                    return Err(invalid("primary key cannot be declared NULL"));
                }
                c.is_nullable = false;
            }
        }
        let name = name.unwrap_or_else(|| {
            let mut candidate = format!("__key_{}", index + 1);
            while names.contains(&candidate) {
                candidate.push('_');
            }
            names.insert(candidate.clone());
            candidate
        });
        constraints.push(KeyConstraint {
            name,
            columns: cols,
            primary,
        });
    }
    Ok(Statement::CreateTable {
        definition: CreateTable {
            name: name(&t.name)?,
            columns,
        },
        constraints,
        if_not_exists: t.if_not_exists,
    })
}

fn data_type(t: sql::DataType) -> Result<DataType, ExecutionError> {
    use sql::DataType as T;
    Ok(match t {
        T::Int(None) | T::Integer(None) | T::BigInt(None) => DataType::Int,
        T::Float(sql::ExactNumberInfo::None)
        | T::Double(sql::ExactNumberInfo::None)
        | T::DoublePrecision
        | T::Real => DataType::Float,
        T::Boolean | T::Bool => DataType::Boolean,
        T::Date => DataType::Date,
        T::Time(None, sql::TimezoneInfo::None) => DataType::Time,
        T::Char(length) | T::Character(length) => DataType::Char {
            length: character_length(length)?,
        },
        T::Varchar(length) | T::CharacterVarying(length) | T::CharVarying(length) => {
            DataType::Varchar {
                max_length: character_length(length)?,
            }
        }
        _ => return Err(unsupported(format!("SQL data type: {t}"))),
    })
}

fn character_length(length: Option<sql::CharacterLength>) -> Result<usize, ExecutionError> {
    match length {
        Some(sql::CharacterLength::IntegerLength { length, unit: None }) if length > 0 => {
            usize::try_from(length).map_err(|_| invalid("character length exceeds platform range"))
        }
        _ => Err(unsupported(
            "CHAR and VARCHAR require an explicit positive length without units",
        )),
    }
}
