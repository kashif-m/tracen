use crate::policy;

fn lines(bound: &policy::Bound, render: impl Fn(&str) -> String) -> String {
    bound
        .fields()
        .keys()
        .map(|name| render(name))
        .collect::<Vec<_>>()
        .join("\n")
}

fn context(bound: &policy::Bound) -> bool {
    bound.allowed().parameter().is_some() || bound.required().guard().is_some()
}

pub(super) fn validator(bound: &policy::Bound) -> String {
    let name = bound.name();
    let input = bound.input();
    let members = lines(bound, |key| format!("        pub {key}: T,"));
    let mapped = lines(bound, |key| {
        format!("                {key}: field({key:?}),")
    });
    let clear = bound
        .fields()
        .keys()
        .map(|key| format!("self.{key}.is_none()"))
        .collect::<Vec<_>>()
        .join(" && ");
    let selected = |key: &str| match bound.required() {
        policy::Required::Only { only, .. } => only.iter().any(|field| field == key),
        policy::Required::Except { except, .. } => !except.iter().any(|field| field == key),
    };
    let (context_type, parameter) = if context(bound) {
        let set = bound
            .allowed()
            .parameter()
            .map(|key| format!("pub {key}: Fields<bool>,"))
            .unwrap_or_default();
        let flag = bound
            .required()
            .guard()
            .map(|key| format!("pub {key}: bool,"))
            .unwrap_or_default();
        (
            format!("    pub struct Context {{ {set} {flag} }}"),
            if set.is_empty() && !bound.fields().keys().any(|name| selected(name)) {
                ", _context: &Context"
            } else {
                ", context: &Context"
            },
        )
    } else {
        (String::new(), "")
    };
    let decisions = lines(bound, |key| {
        let allowed = match bound.allowed() {
            policy::Allowed::Fixed(names) => names.iter().any(|field| field == key).to_string(),
            policy::Allowed::Dynamic { from } => format!("context.{from}.{key}"),
        };
        let guard = match (selected(key), bound.required().guard()) {
            (false, _) => "false".into(),
            (true, None) => "true".into(),
            (true, Some(key)) => format!("context.{key}"),
        };
        format!("            {key}: issue(value.{key}.is_some(), {allowed}, {guard}),")
    });
    format!(
        r#"pub mod {name} {{
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum Issue {{ Missing, Forbidden }}

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct Fields<T> {{
{members}
    }}

    impl<T> Fields<T> {{
        #[must_use]
        pub fn from_fn(field: impl Fn(&'static str) -> T) -> Self {{
            Self {{
{mapped}
            }}
        }}
    }}

    impl Fields<Option<Issue>> {{
        #[must_use]
        pub fn is_clear(&self) -> bool {{ {clear} }}
    }}

{context_type}

    fn issue(present: bool, allowed: bool, selected: bool) -> Option<Issue> {{
        match (present, allowed, selected) {{
            (true, false, _) => Some(Issue::Forbidden),
            (false, true, true) => Some(Issue::Missing),
            _ => None,
        }}
    }}

    #[must_use]
    pub fn inspect(value: &super::{input}{parameter}) -> Fields<Option<Issue>> {{
        Fields {{
{decisions}
        }}
    }}
}}
"#
    )
}

// Host bindings are compiled separately from the application module.
pub(super) fn binding(bound: &policy::Bound) -> String {
    let name = bound.name();
    let parameter = bound.allowed().parameter();
    let mapping = parameter
        .map(|_| {
            let fields = lines(bound, |key| {
                format!("            {key}: case.enabled({key:?})?,")
            });
            format!(
                r#"let set = case.enabled_fields()?;
        let enabled = $pack::{name}::Fields::from_fn(|key| set.contains(key));
        let expected = $pack::{name}::Fields {{
{fields}
        }};
        if enabled != expected {{
            Err(tracen_verify::Error::Check(format!(
                "Fields::from_fn expected {{expected:?}}, got {{enabled:?}}"
            )))?;
        }}"#
            )
        })
        .unwrap_or_default();
    let set = parameter
        .map(|key| format!("{key}: enabled,"))
        .unwrap_or_default();
    let flag = bound
        .required()
        .guard()
        .map(|key| format!("{key}: case.guard()?,"))
        .unwrap_or_default();
    let argument = if context(bound) {
        format!(", &$pack::{name}::Context {{ {set} {flag} }}")
    } else {
        String::new()
    };
    let observations = lines(bound, |key| {
        format!("            ({key:?}, issues.{key}.map(neutral)),")
    });
    format!(
        r#"    ({name:?}, |case| {{
        let value = case.decode_input()?;
        {mapping}
        let issues = $pack::{name}::inspect(&value{argument});
        let neutral = |issue| match issue {{
            $pack::{name}::Issue::Missing => tracen_verify::Issue::Missing,
            $pack::{name}::Issue::Forbidden => tracen_verify::Issue::Forbidden,
        }};
        Ok(tracen_verify::Observations {{
            is_clear: issues.is_clear(),
            fields: vec![
{observations}
            ],
        }})
    }}),
"#
    )
}

pub(super) fn adapters(policies: &[policy::Bound], digest: &str) -> String {
    let bindings = policies.iter().map(binding).collect::<String>();
    format!(
        r#"macro_rules! tracen_bindings {{
    ($pack:ident) => {{
        tracen_verify::Generated {{
    digest: "{digest}",
    bindings: &[
{bindings}    ],
        }}
    }};
}}
"#
    )
}

#[cfg(test)]
mod tests;
