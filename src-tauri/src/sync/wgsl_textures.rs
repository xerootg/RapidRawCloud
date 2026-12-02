//! Specialises WGSL functions that take a texture as a parameter into one
//! copy per global texture they are called with, at shader-load time.
//!
//! Mali Vulkan drivers (r54p3, Pixel 7–10a; upstream CyberTimon/RapidRAW#1954)
//! segfault in `spir2lir` inside `vkCreateComputePipelines` when they compile
//! a function that receives a `texture_2d` as an argument, killing the app on
//! the first thumbnail. Upstream writes such helpers freely (`tap_sample(t,
//! tap)`, `bilinear(t, uv)`, `carried(map, link, p)` …), so the fork used to
//! hand-split them in each affected shader — an edit to re-do on every
//! upstream merge, and one that silently lapsed when upstream added a new
//! shader. This module does the split mechanically instead:
//!
//! * every `fn f(.., t: texture_2d<..>, ..)` is removed;
//! * every call `f(.., G, ..)` where `G` is a module-scope texture binding is
//!   rewritten to `f__G(.., ..)`, and `f__G` is `f` with `t` replaced by `G`;
//! * nested passing (`f` handing its `t` on to `g(t, ..)`) resolves because
//!   `f__G`'s body is rewritten after the substitution, so `g` sees `G`.
//!
//! Same math, no behaviour change: the driver compiles exactly the code the
//! author wrote, minus the parameter indirection. It runs on every platform
//! (not only Android) so upstream's `shaders_compile_on_gpu_backends` CI test
//! and the desktop builds exercise the rewritten sources too. Comments are
//! stripped from the output; nothing else is touched.
//!
//! The rewriter is a small hand-written scanner, not a WGSL parser: it needs
//! only `fn` declarations, parameter lists, brace-matched bodies and call
//! argument lists. Anything it cannot resolve (a texture argument that is not
//! a plain global identifier) is an error, and the caller falls back to the
//! unmodified source — [`validation_tests`] run the real shaders through it
//! so a new upstream pattern fails in CI rather than on a phone.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

/// One `fn` declaration located in the (comment-stripped) source.
struct FnDef {
    name: String,
    /// Byte range of the whole declaration, `fn` through the closing `}`.
    start: usize,
    end: usize,
    /// End of the parameter list (the closing parenthesis).
    params_end: usize,
    /// Byte range of the body, inside the braces.
    body_start: usize,
    body_end: usize,
    params: Vec<Param>,
}

struct Param {
    name: String,
    /// `true` for any `texture_*` type.
    is_texture: bool,
    /// Byte range of this parameter (including attributes) within the source.
    start: usize,
    end: usize,
}

impl FnDef {
    fn texture_param_indices(&self) -> Vec<usize> {
        self.params
            .iter()
            .enumerate()
            .filter(|(_, p)| p.is_texture)
            .map(|(i, _)| i)
            .collect()
    }
}

/// Rewrites `src` so no function takes a texture parameter. Returns the input
/// unchanged (borrowed) when there is nothing to do.
pub fn specialize_texture_params(src: &str) -> Result<Cow<'_, str>, String> {
    let stripped = strip_comments(src);
    let fns = parse_functions(&stripped)?;
    if !fns.iter().any(|f| f.params.iter().any(|p| p.is_texture)) {
        return Ok(Cow::Borrowed(src));
    }
    let globals = texture_globals(&stripped);
    let tex_fns: HashMap<&str, &FnDef> = fns
        .iter()
        .filter(|f| f.params.iter().any(|p| p.is_texture))
        .map(|f| (f.name.as_str(), f))
        .collect();

    let mut rewriter = Rewriter {
        src: &stripped,
        globals: &globals,
        tex_fns: &tex_fns,
        specs: BTreeMap::new(),
        queue: VecDeque::new(),
    };

    // Plain functions (entry points included) keep their place; their bodies
    // are rewritten in situ.
    let mut out = String::with_capacity(stripped.len() * 2);
    let mut cursor = 0;
    for f in &fns {
        out.push_str(&stripped[cursor..f.start]);
        if tex_fns.contains_key(f.name.as_str()) {
            // Dropped: every use is replaced by a specialisation below.
        } else {
            out.push_str(&stripped[f.start..f.body_start]);
            out.push_str(&rewriter.rewrite_body(&stripped[f.body_start..f.body_end], &f.name)?);
            out.push_str(&stripped[f.body_end..f.end]);
        }
        cursor = f.end;
    }
    out.push_str(&stripped[cursor..]);

    // Specialisations may request further specialisations (nested passing);
    // drain until the closure is complete.
    while let Some((name, bound)) = rewriter.queue.pop_front() {
        let text = rewriter.specialize(&name, &bound)?;
        let spec_name = spec_name(&name, &bound);
        rewriter.specs.insert(spec_name, Some(text));
    }
    for text in rewriter.specs.values() {
        out.push_str("\n\n");
        out.push_str(
            text.as_deref()
                .expect("every queued specialisation was generated"),
        );
    }
    out.push('\n');
    Ok(Cow::Owned(out))
}

fn spec_name(name: &str, bound: &[String]) -> String {
    let mut s = String::from(name);
    for g in bound {
        s.push_str("__");
        s.push_str(g);
    }
    s
}

struct Rewriter<'a> {
    src: &'a str,
    globals: &'a HashSet<String>,
    tex_fns: &'a HashMap<&'a str, &'a FnDef>,
    /// Specialisation name → generated text (`None` while queued).
    specs: BTreeMap<String, Option<String>>,
    queue: VecDeque<(String, Vec<String>)>,
}

impl Rewriter<'_> {
    /// Rewrites every call to a texture-parameter function inside `body`.
    /// `context` names the enclosing function for error messages.
    fn rewrite_body(&mut self, body: &str, context: &str) -> Result<String, String> {
        let bytes = body.as_bytes();
        let mut out = String::with_capacity(body.len());
        let mut i = 0;
        while i < bytes.len() {
            let Some((ident_start, ident_end)) = next_identifier(body, i) else {
                out.push_str(&body[i..]);
                break;
            };
            out.push_str(&body[i..ident_start]);
            let ident = &body[ident_start..ident_end];
            let preceded_by_member = ident_start > 0 && bytes[ident_start - 1] == b'.';
            let open = skip_ws(body, ident_end);
            let is_call = open < bytes.len() && bytes[open] == b'(';
            if preceded_by_member || !is_call || !self.tex_fns.contains_key(ident) {
                out.push_str(ident);
                i = ident_end;
                continue;
            }
            let def = self.tex_fns[ident];
            let close = matching_paren(body, open)
                .ok_or_else(|| format!("{context}: unbalanced call to `{ident}`"))?;
            let args = split_top_level(&body[open + 1..close]);
            if args.len() != def.params.len() {
                return Err(format!(
                    "{context}: `{ident}` called with {} arguments, declared with {}",
                    args.len(),
                    def.params.len()
                ));
            }
            let mut bound = Vec::new();
            let mut kept = Vec::new();
            for (param, arg) in def.params.iter().zip(&args) {
                let arg = arg.trim();
                if param.is_texture {
                    if !self.globals.contains(arg) {
                        return Err(format!(
                            "{context}: `{ident}` receives `{arg}` for texture parameter \
                             `{}`, which is not a module-scope texture binding",
                            param.name
                        ));
                    }
                    bound.push(arg.to_string());
                } else {
                    kept.push(self.rewrite_body(arg, context)?);
                }
            }
            let name = spec_name(ident, &bound);
            if !self.specs.contains_key(&name) {
                self.specs.insert(name.clone(), None);
                self.queue.push_back((ident.to_string(), bound));
            }
            out.push_str(&name);
            out.push('(');
            out.push_str(&kept.join(", "));
            out.push(')');
            i = close + 1;
        }
        Ok(out)
    }

    /// `f` with its texture parameters removed and each replaced by the
    /// global it is bound to, body rewritten for nested calls.
    fn specialize(&mut self, name: &str, bound: &[String]) -> Result<String, String> {
        let def = self.tex_fns[name];
        let tex_indices = def.texture_param_indices();
        debug_assert_eq!(tex_indices.len(), bound.len());

        // Signature: `fn <spec name>(<non-texture params>) -> ...`.
        let mut text = String::new();
        text.push_str("fn ");
        text.push_str(&spec_name(name, bound));
        text.push('(');
        let kept: Vec<&str> = def
            .params
            .iter()
            .filter(|p| !p.is_texture)
            .map(|p| self.src[p.start..p.end].trim())
            .collect();
        text.push_str(&kept.join(", "));
        text.push_str(&self.src[def.params_end..def.body_start]);

        let mut body = self.src[def.body_start..def.body_end].to_string();
        for (idx, global) in tex_indices.iter().zip(bound) {
            body = replace_identifier(&body, &def.params[*idx].name, global);
        }
        let context = spec_name(name, bound);
        text.push_str(&self.rewrite_body(&body, &context)?);
        text.push_str(&self.src[def.body_end..def.end]);
        Ok(text)
    }
}

/// Module-scope `var NAME: texture_*` bindings.
fn texture_globals(src: &str) -> HashSet<String> {
    let mut out = HashSet::new();
    let mut i = 0;
    while let Some((s, e)) = next_identifier(src, i) {
        i = e;
        if &src[s..e] != "var" {
            continue;
        }
        // `var<storage, ..> name` is never a texture; only bare `var name: texture_*`.
        let Some((ns, ne)) = next_identifier(src, e) else {
            break;
        };
        if src[e..ns].trim() != "" {
            continue;
        }
        let colon = skip_ws(src, ne);
        if src.as_bytes().get(colon) != Some(&b':') {
            continue;
        }
        let ty = skip_ws(src, colon + 1);
        if src[ty..].starts_with("texture_") {
            out.insert(src[ns..ne].to_string());
        }
    }
    out
}

/// Every `fn` declaration, in source order.
fn parse_functions(src: &str) -> Result<Vec<FnDef>, String> {
    let bytes = src.as_bytes();
    let mut fns = Vec::new();
    let mut i = 0;
    while let Some((s, e)) = next_identifier(src, i) {
        i = e;
        if &src[s..e] != "fn" {
            continue;
        }
        let Some((ns, ne)) = next_identifier(src, e) else {
            return Err("`fn` without a name".into());
        };
        let name = src[ns..ne].to_string();
        let open = skip_ws(src, ne);
        if bytes.get(open) != Some(&b'(') {
            return Err(format!("`fn {name}`: expected `(`"));
        }
        let close = matching_paren(src, open)
            .ok_or_else(|| format!("`fn {name}`: unbalanced parameters"))?;
        let body_open = src[close..]
            .find('{')
            .map(|o| close + o)
            .ok_or_else(|| format!("`fn {name}`: missing body"))?;
        let body_close = matching_brace(src, body_open)
            .ok_or_else(|| format!("`fn {name}`: unbalanced body"))?;
        let params = split_top_level_ranges(src, open + 1, close)
            .into_iter()
            .filter(|(s, e)| !src[*s..*e].trim().is_empty())
            .map(|(s, e)| parse_param(src, s, e))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| format!("`fn {name}`: {err}"))?;
        fns.push(FnDef {
            name,
            start: s,
            end: body_close + 1,
            params_end: close,
            body_start: body_open + 1,
            body_end: body_close,
            params,
        });
        i = body_close + 1;
    }
    Ok(fns)
}

/// `@attr(..) name: type` → [`Param`]; attributes are kept in the range.
fn parse_param(src: &str, start: usize, end: usize) -> Result<Param, String> {
    let text = &src[start..end];
    let colon = text
        .rfind(':')
        .ok_or_else(|| format!("parameter `{}` has no type", text.trim()))?;
    let ty = text[colon + 1..].trim();
    let before = &text[..colon];
    // The parameter name is the last identifier before the colon (attributes
    // such as `@builtin(position)` come first).
    let name = before
        .trim_end()
        .rsplit(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .next()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("parameter `{}` has no name", text.trim()))?
        .to_string();
    Ok(Param {
        name,
        is_texture: ty.starts_with("texture_"),
        start,
        end,
    })
}

/// Comments removed (`//` to end of line, `/* */` blocks); everything else verbatim.
fn strip_comments(src: &str) -> String {
    let mut out = String::with_capacity(src.len());
    let mut rest = src;
    loop {
        let line = rest.find("//");
        let block = rest.find("/*");
        let next = match (line, block) {
            (None, None) => {
                out.push_str(rest);
                return out;
            }
            (Some(l), Some(b)) => l.min(b),
            (Some(l), None) => l,
            (None, Some(b)) => b,
        };
        out.push_str(&rest[..next]);
        if rest[next..].starts_with("//") {
            rest = rest[next..].find('\n').map_or("", |n| &rest[next + n..]);
        } else {
            let after = &rest[next + 2..];
            rest = after.find("*/").map_or("", |n| &after[n + 2..]);
        }
    }
}

fn is_ident_char(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_'
}

/// The next identifier at or after `from`: `(start, end)`.
fn next_identifier(src: &str, from: usize) -> Option<(usize, usize)> {
    let bytes = src.as_bytes();
    let mut i = from;
    while i < bytes.len() {
        if is_ident_char(bytes[i]) && !bytes[i].is_ascii_digit() {
            let start = i;
            while i < bytes.len() && is_ident_char(bytes[i]) {
                i += 1;
            }
            return Some((start, i));
        }
        if bytes[i].is_ascii_digit() {
            // Skip numeric literals (including `1e5`, `0x1f`, `2.5f`) whole.
            while i < bytes.len() && (is_ident_char(bytes[i]) || bytes[i] == b'.') {
                i += 1;
            }
            continue;
        }
        i += 1;
    }
    None
}

fn skip_ws(src: &str, mut i: usize) -> usize {
    let bytes = src.as_bytes();
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    i
}

fn matching_paren(src: &str, open: usize) -> Option<usize> {
    matching(src, open, b'(', b')')
}

fn matching_brace(src: &str, open: usize) -> Option<usize> {
    matching(src, open, b'{', b'}')
}

fn matching(src: &str, open: usize, l: u8, r: u8) -> Option<usize> {
    let bytes = src.as_bytes();
    let mut depth = 0usize;
    for (i, &c) in bytes.iter().enumerate().skip(open) {
        if c == l {
            depth += 1;
        } else if c == r {
            depth -= 1;
            if depth == 0 {
                return Some(i);
            }
        }
    }
    None
}

/// Byte ranges of the top-level comma-separated items in `src[start..end]`
/// (commas inside `()`, `[]` and generic `<>` do not split). A `<` counts as
/// a generic opener only when glued to an identifier on both sides
/// (`array<f32, 4>`, `vec2<f32>`), so comparisons (`x < y`, `x > 0.0`) in
/// call arguments are left alone.
fn split_top_level_ranges(src: &str, start: usize, end: usize) -> Vec<(usize, usize)> {
    let bytes = src.as_bytes();
    let mut out = Vec::new();
    let mut depth = 0i32;
    let mut angle = 0i32;
    let mut item_start = start;
    for i in start..end {
        match bytes[i] {
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth -= 1,
            b'<' if i > 0
                && is_ident_char(bytes[i - 1])
                && bytes.get(i + 1).is_some_and(|c| is_ident_char(*c)) =>
            {
                angle += 1;
            }
            b'>' if angle > 0 => angle -= 1,
            b',' if depth == 0 && angle == 0 => {
                out.push((item_start, i));
                item_start = i + 1;
            }
            _ => {}
        }
    }
    out.push((item_start, end));
    out
}

fn split_top_level(text: &str) -> Vec<&str> {
    let ranges = split_top_level_ranges(text, 0, text.len());
    if text.trim().is_empty() {
        return Vec::new();
    }
    ranges.into_iter().map(|(s, e)| &text[s..e]).collect()
}

/// `name` → `with` wherever `name` is a whole identifier that is not a member
/// access (`.name`).
fn replace_identifier(body: &str, name: &str, with: &str) -> String {
    let bytes = body.as_bytes();
    let mut out = String::with_capacity(body.len());
    let mut i = 0;
    while let Some((s, e)) = next_identifier(body, i) {
        out.push_str(&body[i..s]);
        if &body[s..e] == name && !(s > 0 && bytes[s - 1] == b'.') {
            out.push_str(with);
        } else {
            out.push_str(&body[s..e]);
        }
        i = e;
    }
    out.push_str(&body[i..]);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rewrite(src: &str) -> String {
        specialize_texture_params(src).unwrap().into_owned()
    }

    #[test]
    fn untouched_without_texture_parameters() {
        let src =
            "@group(0) @binding(0) var t0: texture_2d<f32>;\nfn f(x: f32) -> f32 { return x; }\n";
        assert!(matches!(
            specialize_texture_params(src).unwrap(),
            Cow::Borrowed(_)
        ));
    }

    #[test]
    fn splits_one_copy_per_global() {
        let src = "\
@group(0) @binding(0) var t0: texture_2d<f32>;
@group(0) @binding(1) var t1: texture_2d<f32>;
fn tap(t: texture_2d<f32>, p: vec2<i32>) -> vec4<f32> {
    return textureLoad(t, p, 0); // comment
}
@compute @workgroup_size(8, 8, 1)
fn main(@builtin(global_invocation_id) id: vec3<u32>) {
    let a = tap(t0, vec2<i32>(id.xy));
    let b = tap(t1, vec2<i32>(id.xy)) + tap(t0, vec2<i32>(0, 0));
}
";
        let out = rewrite(src);
        assert!(!out.contains("fn tap(t: texture_2d"), "{out}");
        assert!(out.contains("let a = tap__t0(vec2<i32>(id.xy));"), "{out}");
        assert!(
            out.contains("tap__t1(vec2<i32>(id.xy)) + tap__t0(vec2<i32>(0, 0))"),
            "{out}"
        );
        assert!(
            out.contains(
                "fn tap__t0(p: vec2<i32>) -> vec4<f32> {\n    return textureLoad(t0, p, 0); \n}"
            ),
            "{out}"
        );
        assert!(
            out.contains(
                "fn tap__t1(p: vec2<i32>) -> vec4<f32> {\n    return textureLoad(t1, p, 0); \n}"
            ),
            "{out}"
        );
        assert_eq!(out.matches("fn tap__t0(").count(), 1);
    }

    #[test]
    fn nested_passing_and_two_texture_parameters() {
        let src = "\
@group(0) @binding(0) var t0: texture_2d<f32>;
@group(0) @binding(1) var t1: texture_2d<f32>;
fn bilinear(t: texture_2d<f32>, f: vec2<f32>) -> vec4<f32> { return textureLoad(t, vec2<i32>(f), 0); }
fn carried(map: texture_2d<f32>, link: texture_2d<f32>, p: vec2<f32>) -> vec4<f32> {
    let step = bilinear(link, p);
    let scale = vec2<f32>(textureDimensions(map)) / vec2<f32>(textureDimensions(link));
    return bilinear(map, (p + step.xy) * scale);
}
fn main() {
    let a = carried(t0, t1, vec2<f32>(0.0));
    let b = carried(t1, t0, vec2<f32>(1.0));
}
";
        let out = rewrite(src);
        assert!(out.contains("carried__t0__t1(vec2<f32>(0.0))"), "{out}");
        assert!(out.contains("carried__t1__t0(vec2<f32>(1.0))"), "{out}");
        assert!(
            out.contains("fn carried__t0__t1(p: vec2<f32>) -> vec4<f32> {"),
            "{out}"
        );
        assert!(out.contains("let step = bilinear__t1(p);\n    let scale = vec2<f32>(textureDimensions(t0)) / vec2<f32>(textureDimensions(t1));\n    return bilinear__t0((p + step.xy) * scale);"), "{out}");
        assert!(out.contains("fn bilinear__t0(f: vec2<f32>) -> vec4<f32> { return textureLoad(t0, vec2<i32>(f), 0); }"), "{out}");
        assert!(out.contains("fn bilinear__t1("), "{out}");
        assert!(
            !out.contains("texture_2d<f32>,") && !out.contains(": texture_2d<f32>)"),
            "{out}"
        );
    }

    #[test]
    fn member_access_and_prefixes_are_not_substituted() {
        let src = "\
@group(0) @binding(0) var tex: texture_2d<f32>;
struct S { t: f32, tt: f32 }
fn f(t: texture_2d<f32>, s: S) -> f32 { let tt = s.t + s.tt; return tt + f32(textureDimensions(t).x); }
fn main() { let s = S(1.0, 2.0); let v = f(tex, s); }
";
        let out = rewrite(src);
        assert!(out.contains("fn f__tex(s: S) -> f32 { let tt = s.t + s.tt; return tt + f32(textureDimensions(tex).x); }"), "{out}");
        assert!(out.contains("let v = f__tex(s);"), "{out}");
    }

    #[test]
    fn non_global_texture_argument_is_an_error() {
        let src = "\
@group(0) @binding(0) var t0: texture_2d<f32>;
fn f(t: texture_2d<f32>) -> f32 { return 0.0; }
fn main() { let v = f(textures[0]); }
";
        assert!(specialize_texture_params(src).is_err());
    }

    #[test]
    fn storage_vars_and_samplers_are_not_texture_globals() {
        let src = "\
@group(0) @binding(0) var<storage, read> data: array<f32>;
@group(0) @binding(1) var samp: sampler;
@group(0) @binding(2) var img: texture_2d<f32>;
";
        let g = texture_globals(src);
        assert_eq!(g.into_iter().collect::<Vec<_>>(), vec!["img".to_string()]);
    }
}

/// The real shaders, composed the way the app composes them, must rewrite
/// cleanly and still validate with naga after the rewrite.
#[cfg(test)]
mod validation_tests {
    use super::specialize_texture_params;

    fn validate(label: &str, source: &str) -> String {
        let rewritten = specialize_texture_params(source)
            .unwrap_or_else(|e| panic!("{label}: rewrite failed: {e}"))
            .into_owned();
        assert!(
            !super::parse_functions(&super::strip_comments(&rewritten))
                .unwrap()
                .iter()
                .any(|f| f.params.iter().any(|p| p.is_texture)),
            "{label}: a texture-parameter function survived the rewrite"
        );
        let module = wgpu::naga::front::wgsl::parse_str(&rewritten).unwrap_or_else(|e| {
            panic!(
                "{label}: rewritten WGSL does not parse: {}",
                e.emit_to_string(&rewritten)
            )
        });
        wgpu::naga::valid::Validator::new(
            wgpu::naga::valid::ValidationFlags::all(),
            wgpu::naga::valid::Capabilities::all(),
        )
        .validate(&module)
        .unwrap_or_else(|e| panic!("{label}: rewritten WGSL does not validate: {e:?}"));
        rewritten
    }

    #[test]
    fn every_shader_composition_rewrites_and_validates() {
        use crate::render::color_space::with_shader_prelude;
        let common = include_str!("../shaders/compute_common.wgsl");
        for (label, source) in [
            ("transform", include_str!("../shaders/transform.wgsl")),
            ("relight", include_str!("../shaders/relight.wgsl")),
            ("fog", include_str!("../shaders/fog.wgsl")),
            ("lens_blur", include_str!("../shaders/lens_blur.wgsl")),
            (
                "light_effects",
                include_str!("../shaders/light_effects.wgsl"),
            ),
            ("pixelate", include_str!("../shaders/pixelate.wgsl")),
            (
                "video_compose",
                include_str!("../shaders/video_compose.wgsl"),
            ),
            ("optical_flow", include_str!("../shaders/optical_flow.wgsl")),
            ("range_mask", include_str!("../shaders/range_mask.wgsl")),
            ("stamps", include_str!("../shaders/stamps.wgsl")),
        ] {
            let out = validate(
                label,
                &with_shader_prelude(&format!("{}\n{}", source, common)),
            );
            if label == "optical_flow" {
                // The nested, two-texture cases upstream's flow shader relies on.
                for name in [
                    "fn carried__t0__t2(",
                    "fn carried__t1__t3(",
                    "fn pulled__",
                    "fn splat_cost__t2__t1(",
                ] {
                    assert!(out.contains(name), "optical_flow: missing {name}");
                }
            }
        }
        validate(
            "video",
            &with_shader_prelude(&format!(
                "{}\n{}\n{}",
                include_str!("../shaders/video.wgsl"),
                include_str!("../shaders/lut.wgsl"),
                common
            )),
        );
        validate(
            "shader (8-bit)",
            &crate::render::gpu::pipelines::output_shader_source(
                crate::render::gpu::processor::RenderOutputPrecision::EightBit,
            ),
        );
        validate(
            "display",
            &with_shader_prelude(include_str!("../shaders/display.wgsl")),
        );
        validate(
            "guided",
            &with_shader_prelude(include_str!("../shaders/guided.wgsl")),
        );
        validate(
            "develop",
            &with_shader_prelude(include_str!("../shaders/develop.wgsl")),
        );
        validate("blur", include_str!("../shaders/blur.wgsl"));
        validate("motion_blur", include_str!("../shaders/motion_blur.wgsl"));
        validate("demosaic", include_str!("../shaders/demosaic.wgsl"));
        validate("capture", include_str!("../shaders/capture.wgsl"));
    }

    /// Every WGSL shader module the app creates must go through the hook, or
    /// a future upstream shader with texture parameters crashes Mali again.
    #[test]
    fn every_shader_source_site_uses_the_hook() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut missing = Vec::new();
        let mut stack = vec![root];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    stack.push(path);
                    continue;
                }
                if path.extension().is_none_or(|e| e != "rs") {
                    continue;
                }
                let text = std::fs::read_to_string(&path).unwrap();
                for (i, _) in text.match_indices("ShaderSource::Wgsl(") {
                    let window = &text[i..(i + 200).min(text.len())];
                    if !window.contains("sync::hooks::wgsl(") {
                        let line = text[..i].matches('\n').count() + 1;
                        missing.push(format!("{}:{line}", path.display()));
                    }
                }
            }
        }
        assert!(
            missing.is_empty(),
            "ShaderSource::Wgsl without `crate::sync::hooks::wgsl(..)` at:\n{}",
            missing.join("\n")
        );
    }
}
