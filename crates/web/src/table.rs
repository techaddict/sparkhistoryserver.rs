//! Tables with pages that the server sorts, after Spark's `PagedTable`.
use crate::layout::tooltip_span;
use crate::request::{Problem, Request, Result, bad, decode, decode_once, number};
use crate::text::{encode_url, text};
use maud::{Markup, PreEscaped, html};
use shs_replay::scala_order::mutable_map_order;
use std::cmp::Ordering;

pub struct Column<'a, T> {
    pub name: &'a str,
    pub tooltip: &'a str,
    /// `None` if the table can't be sorted by this column.
    pub order: Option<fn(&T, &T) -> Ordering>,
}

impl<'a, T> Column<'a, T> {
    pub fn new(name: &'a str, tooltip: &'a str, order: Option<fn(&T, &T) -> Ordering>) -> Self {
        Self { name, tooltip, order }
    }
}

pub struct Table<'a, T> {
    /// Starts the names of the table's parameters.
    pub tag: &'a str,
    pub id: &'a str,
    pub class: &'a str,
    pub columns: Vec<Column<'a, T>>,
    /// The column that gives the order at the start, which is the other way round then.
    pub default_sort: &'a str,
    /// What Spark says about a column that is not there, and about one that can't be sorted.
    pub complaints: [&'a str; 2],
    /// The address of the page, with the parameters that aren't about this table.
    pub path: String,
    /// The part after `#` in the links of the pages, if any.
    pub anchor: &'a str,
    /// The part after `#` in the links of the column names.
    pub header_anchor: &'a str,
}

/// The complaints of most tables.
pub const UNKNOWN: [&str; 2] = ["Unknown column", "Unsortable column"];

/// The part of a table that a request asks for.
struct Choice {
    sort: String,
    descending: bool,
    page_size: i32,
}

impl Choice {
    fn read(request: &Request, tag: &str, default_sort: &str) -> Result<Self> {
        let sort = sort_column(request, tag)?.unwrap_or_else(|| default_sort.to_owned());
        let descending = request.flag(&format!("{tag}.desc"))?.unwrap_or(sort == default_sort);
        let page_size = request.number(&format!("{tag}.pageSize"), 100)?;
        Ok(Self { sort, descending, page_size })
    }
}

/// The column that the request sorts by.
pub fn sort_column(request: &Request, tag: &str) -> Result<Option<String>> {
    request.param(&format!("{tag}.sort")).map(decode).transpose()
}

/// The page to show. Spark reads it before anything else, even for a table without rows.
pub fn page_number(request: &Request, tag: &str) -> Result<i32> {
    request.number(&format!("{tag}.page"), 1)
}

impl<T> Table<'_, T> {
    pub fn show(
        &self,
        request: &Request,
        page: i32,
        rows: Vec<T>,
        row: impl Fn(&T) -> Markup,
    ) -> Result<Markup> {
        self.show_some(request, page, rows, |shown| {
            Ok(html! { @for item in shown { (row(item)) } })
        })
    }

    /// `body` gets only the rows of the page, for rows that take work to show.
    pub fn show_some(
        &self,
        request: &Request,
        page: i32,
        mut rows: Vec<T>,
        body: impl FnOnce(&mut [T]) -> Result<Markup>,
    ) -> Result<Markup> {
        let choice = Choice::read(request, self.tag, self.default_sort)?;
        let column = self.columns.iter().find(|column| column.name == choice.sort);
        let [unknown, unsortable] = self.complaints;
        let wrong = |complaint: &str| bad(format!("{complaint}: {}", choice.sort));
        let order = column.ok_or_else(|| wrong(unknown))?.order.ok_or_else(|| wrong(unsortable))?;
        match choice.descending {
            true => rows.sort_by(|a, b| order(b, a)),
            false => rows.sort_by(order),
        }
        // With a size that is not above 0, all rows are on one page. The numbers wrap as in Java.
        let count = i32::try_from(rows.len()).unwrap_or(i32::MAX);
        let size = if choice.page_size <= 0 { count.max(1) } else { choice.page_size };
        let pages = count.wrapping_add(size).wrapping_sub(1) / size;
        let page = if page <= 0 { 1 } else { page.min(pages) };
        let start = page.wrapping_sub(1).wrapping_mul(size).max(0) as usize;
        let end = count.min(page.wrapping_mul(size)).max(0) as usize;
        let shown = rows.get_mut(start..end).unwrap_or_default();
        let body = body(shown)?;

        let desc = choice.descending;
        let sort = format!("{0}.sort={1}&{0}.desc={desc}", self.tag, encode_url(&choice.sort));
        let anchor = match self.anchor {
            "" => String::new(),
            anchor => format!("#{anchor}"),
        };
        let navigation = Navigation {
            page,
            pages,
            size,
            tag: self.tag,
            form: format!("{}&{sort}{anchor}", self.path),
            link: &|page| {
                format!(
                    "{}&{tag}.page={page}&{sort}&{tag}.pageSize={}{anchor}",
                    self.path,
                    choice.page_size,
                    tag = self.tag
                )
            },
        };
        let hidden = navigation.hidden_fields()?;
        Ok(html! {
            div {
                (navigation.show(&format!("{}-top", self.id), &hidden))
                table #(self.id) class=(self.class) {
                    thead { tr { @for column in &self.columns { (self.header(column, &choice)) } } }
                    tbody { (body) }
                }
                (navigation.show(&format!("{}-bottom", self.id), &hidden))
            }
        })
    }

    fn header(&self, column: &Column<T>, choice: &Choice) -> Markup {
        let sorted = column.name == choice.sort;
        let title = html! {
            (column.name)
            @if sorted { (PreEscaped(if choice.descending { "&nbsp;▾" } else { "&nbsp;▴" })) }
        };
        let title = tooltip_span(title, column.tooltip);
        if column.order.is_none() {
            return html! { th { (title) } };
        }
        let order = match sorted {
            true => format!("&{}.desc={}", self.tag, !choice.descending),
            false => String::new(),
        };
        let link = format!(
            "{}&{tag}.sort={}{order}&{tag}.pageSize={}#{}",
            self.path,
            encode_url(column.name),
            choice.page_size,
            self.header_anchor,
            tag = self.tag
        );
        html! { th { a href=(PreEscaped(link)) { (title) } } }
    }
}

struct Navigation<'a> {
    page: i32,
    pages: i32,
    size: i32,
    tag: &'a str,
    /// Where the form goes, with the order of the table.
    form: String,
    link: &'a dyn Fn(i32) -> String,
}

impl Navigation<'_> {
    /// The parameters that the form must keep, because a browser drops those of its address.
    fn hidden_fields(&self) -> Result<Vec<(String, String)>> {
        let query = self.form.split_once('?').map_or("", |(_, query)| query);
        let query = query.split('#').next().unwrap_or_default();
        let mut fields: Vec<(String, String)> = Vec::new();
        for part in query.split('&').map(str::trim).filter(|part| !part.is_empty()) {
            let entry = part.split_once('=').filter(|(_, value)| !value.contains('='));
            let Some((name, value)) = entry else {
                return Err(bad(format!("Chunk [{part}] is not a valid entry")));
            };
            if fields.iter().any(|(known, _)| known == name) {
                return Err(bad(format!("Duplicate key [{name}] found.")));
            }
            fields.push((name.to_owned(), value.to_owned()));
        }
        for (_, value) in &mut fields {
            *value = decode_once(value)?;
        }
        let own = ["page", "pageSize"].map(|name| format!("{}.{name}", self.tag));
        fields.retain(|(name, _)| !own.contains(name));
        // Spark puts them into a Scala map.
        mutable_map_order(&mut fields, |(name, _)| name);
        Ok(fields)
    }

    fn show(&self, id: &str, hidden: &[(String, String)]) -> Markup {
        const GROUP: i32 = 10;
        let (page, pages) = (self.page, self.pages);
        let group = (page - 1) / GROUP;
        let start = group * GROUP + 1;
        let jump = |to: i32, name: &str, sign: &str| {
            html! {
                li.page-item {
                    a.page-link href=(PreEscaped((self.link)(to))) aria-label=(name) {
                        span aria-hidden="true" { (sign) }
                    }
                }
            }
        };
        html! {
            ."d-flex justify-content-between align-items-center mb-3" {
                ."d-flex align-items-center" {
                    span.pe-1 { "Page: " }
                    ul."pagination mb-0" {
                        @if group > 0 { (jump(start - GROUP, "Previous Group", "<<")) }
                        @if page > 1 { (jump(page - 1, "Previous", "<")) }
                        @for number in start..=pages.min(start + GROUP - 1) {
                            @if number == page {
                                li."page-item disabled" { a.page-link href="#" { (number) } }
                            } @else {
                                li.page-item {
                                    a.page-link href=(PreEscaped((self.link)(number))) { (number) }
                                }
                            }
                        }
                        @if page < pages { (jump(page + 1, "Next", ">")) }
                        @if group < (pages - 1) / GROUP {
                            (jump(start + GROUP, "Next Group", ">>"))
                        }
                    }
                }
                div {
                    form id={ "form-" (id) "-page" } method="get" action=(PreEscaped(&self.form))
                        ."d-flex align-items-center gap-1 mb-0" {
                        @for (name, value) in hidden {
                            input type="hidden" name=(name) value=(value);
                        }
                        label.text-nowrap { (pages) " Pages. Jump to" }
                        input."form-control form-control-sm" type="text"
                            name={ (self.tag) ".page" } id={ "form-" (id) "-page-no" }
                            value=(page) style="width: 60px;";
                        label.text-nowrap { ". Show " }
                        input."form-control form-control-sm" type="text"
                            id={ "form-" (id) "-page-size" } name={ (self.tag) ".pageSize" }
                            value=(self.size) style="width: 60px;";
                        label.text-nowrap { "items in a page." }
                        button."btn btn-outline-secondary btn-sm" type="submit" { "Go" }
                    }
                }
            }
        }
    }
}

/// Puts a message in place of a table whose parameters are wrong.
pub fn or_message(kind: &str, table: Result<Markup>) -> Result<Markup> {
    let (class, message) = match table {
        Err(Problem::BadRequest(message)) => ("IllegalArgumentException", message),
        Err(Problem::BadNumber(message)) => ("NumberFormatException", message),
        table => return table,
    };
    Ok(html! {
        ."alert alert-danger" {
            p { "Error while rendering " (kind) " table:" }
            pre { "java.lang." (class) ": " (text(&message)) }
        }
    })
}

pub fn required_number(request: &Request, name: &str) -> Result<i32> {
    number(request.required(name)?)
}
