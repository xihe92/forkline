//! The `interface!` macro: declare which request-map keys a module touches.
//!
//! ```ignore
//! forkline::interface! {
//!     pub struct QuoteIo {
//!         read      order:    Order,
//!         read      coupon:   Option<Coupon>,
//!         engraved  price:    i64,
//!         tentative discount: i64,
//!         erased    receipt:  String,
//!     }
//! }
//! ```
//!
//! generates `QuoteIo<'a>` with
//!
//! * `read k: T`: `fn order(&self) -> &Order`. The key must be there: the
//!   plan checks prove it, and the engine checks it before the module runs.
//! * `read k: Option<T>`: `fn coupon(&self) -> Option<&Coupon>`, for a key
//!   that may be absent. The key's type in the plan is `T`.
//! * `engraved`: written here for sure, and nothing writes or erases it
//!   afterwards. `fn price(&self) -> Option<&i64>`, `fn set_price(&mut self,
//!   value: i64)`, `fn price_mut(&mut self) -> Option<&mut i64>`, and
//!   `fn price_or_default(&mut self) -> Option<&mut i64>`, which stores the
//!   type's default first if the key is absent (for types with `Default`).
//! * `tentative`: may be set or changed, or left alone; the same methods as
//!   `engraved`, but the key may be absent afterwards.
//! * `erased`: erased here. `fn receipt(&self) -> Option<&String>` and
//!   `fn erase_receipt(&mut self)`.
//!
//! and implements `Interface<'a>` with a `CONTRACT` listing every key.
//!
//! Generated code refers to `::forkline`. Crates that depend on
//! `forkline-core` directly can say so with `#[forkline(crate = forkline_core)]`
//! on the struct.

#![forbid(unsafe_code)]

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{format_ident, quote};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{Attribute, Ident, Path, Token, Type, Visibility, braced};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Read,
    ReadOpt,
    Engraved,
    Tentative,
    Erased,
}

struct Field {
    attrs: Vec<Attribute>,
    access: Access,
    name: Ident,
    ty: Type,
}

impl Parse for Field {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let attrs = input.call(Attribute::parse_outer)?;
        const WORDS: &str = "`read`, `engraved`, `tentative` or `erased`";
        if input.peek(Token![in]) {
            return Err(input.error(format!(
                "`in` is no longer an access word: write `read` (see the CHANGELOG); expected {WORDS}"
            )));
        }
        let word: Ident = input.parse()?;
        let access = match word.to_string().as_str() {
            "read" => Access::Read,
            "engraved" => Access::Engraved,
            "tentative" => Access::Tentative,
            "erased" => Access::Erased,
            old @ ("opt" | "out" | "inout" | "unset" | "optunset" | "outunset" | "inoutunset") => {
                return Err(syn::Error::new(
                    word.span(),
                    format!("`{old}` is no longer an access word (see the CHANGELOG); expected {WORDS}"),
                ));
            }
            _ => return Err(syn::Error::new(word.span(), format!("expected {WORDS} before the key name"))),
        };
        let name: Ident = input.parse()?;
        input.parse::<Token![:]>()?;
        let ty: Type = input.parse()?;
        // `read k: Option<T>` reads a key of type `T` that may be absent.
        if access == Access::Read
            && let Some(inner) = option_inner(&ty)
        {
            return Ok(Field { attrs, access: Access::ReadOpt, name, ty: inner });
        }
        Ok(Field { attrs, access, name, ty })
    }
}

/// `T` when `ty` is `Option<T>` (or a path ending in `Option<T>`).
fn option_inner(ty: &Type) -> Option<Type> {
    // A type passed in by another macro arrives wrapped in an invisible group.
    let path = match ty {
        Type::Group(group) => return option_inner(&group.elem),
        Type::Paren(paren) => return option_inner(&paren.elem),
        Type::Path(path) => path,
        _ => return None,
    };
    if path.qself.is_some() {
        return None;
    }
    let last = path.path.segments.last()?;
    if last.ident != "Option" {
        return None;
    }
    let syn::PathArguments::AngleBracketed(args) = &last.arguments else { return None };
    match args.args.first() {
        Some(syn::GenericArgument::Type(inner)) if args.args.len() == 1 => Some(inner.clone()),
        _ => None,
    }
}

struct InterfaceDef {
    attrs: Vec<Attribute>,
    krate: Path,
    vis: Visibility,
    name: Ident,
    fields: Vec<Field>,
}

fn take_crate_attr(attrs: &mut Vec<Attribute>) -> syn::Result<Option<Path>> {
    let mut krate = None;
    let mut keep = Vec::with_capacity(attrs.len());
    for attr in attrs.drain(..) {
        if attr.path().is_ident("forkline") {
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("crate") {
                    krate = Some(meta.value()?.parse::<Path>()?);
                    Ok(())
                } else {
                    Err(meta.error("expected `crate = path`"))
                }
            })?;
        } else {
            keep.push(attr);
        }
    }
    *attrs = keep;
    Ok(krate)
}

impl Parse for InterfaceDef {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut attrs = input.call(Attribute::parse_outer)?;
        let krate = take_crate_attr(&mut attrs)?.unwrap_or_else(|| syn::parse_quote!(::forkline));
        let vis: Visibility = input.parse()?;
        input.parse::<Token![struct]>()?;
        let name: Ident = input.parse()?;
        let body;
        braced!(body in input);
        let fields: Punctuated<Field, Token![,]> = body.parse_terminated(Field::parse, Token![,])?;
        if !input.is_empty() {
            return Err(input.error("expected one struct per interface! call"));
        }
        Ok(InterfaceDef { attrs, krate, vis, name, fields: fields.into_iter().collect() })
    }
}

fn expand(def: InterfaceDef) -> syn::Result<TokenStream2> {
    let InterfaceDef { attrs, krate, vis, name, fields } = def;
    let rt = quote!(#krate::__rt);

    let mut seen = std::collections::HashSet::new();
    for f in &fields {
        if !seen.insert(f.name.to_string()) {
            return Err(syn::Error::new(f.name.span(), format!("key `{}` is declared twice", f.name)));
        }
    }

    let lt = syn::Lifetime::new("'__fl", Span::call_site());
    let mut specs = Vec::new();
    let mut methods = Vec::new();
    let mut asserts = Vec::new();

    for (index, f) in fields.iter().enumerate() {
        let Field { attrs, access, name: key, ty } = f;
        let key_str = key.to_string();
        let access_tok = match access {
            Access::Read => quote!(#rt::Access::Read),
            Access::ReadOpt => quote!(#rt::Access::ReadOpt),
            Access::Engraved => quote!(#rt::Access::Engraved),
            Access::Tentative => quote!(#rt::Access::Tentative),
            Access::Erased => quote!(#rt::Access::Erased),
        };
        specs.push(quote! {
            #rt::KeySpec {
                name: #key_str,
                access: #access_tok,
                type_id: #rt::type_id_of::<#ty>,
                type_name: #rt::type_name_of::<#ty>,
                list: #rt::list_ops_of::<#ty>,
            }
        });
        asserts.push(quote! { #rt::assert_map_value::<#ty>(); });

        let set = format_ident!("set_{}", key);
        let get_mut = format_ident!("{}_mut", key);
        let erase = format_ident!("erase_{}", key);
        let or_default = format_ident!("{}_or_default", key);
        let doc_get = format!("The value of `{key_str}`, if present.");
        let doc_set = format!("Set `{key_str}`.");
        let doc_mut = format!("Mutable access to `{key_str}`, if present (copied first if a fork shares it).");
        let doc_erase = format!("Erase `{key_str}` from the map.");
        let doc_or_default = format!(
            "Mutable access to `{key_str}`, storing its type's default first if it is absent (copied first if a \
             fork shares it). `None` only if this view was bound without the key's slot, which the engine never does."
        );
        let getter = quote! {
            #(#attrs)*
            #[doc = #doc_get]
            #[inline]
            pub fn #key(&self) -> ::core::option::Option<&#ty> {
                let slot = #rt::slot_at(self.slots, #index)?;
                self.map.get::<#ty>(slot)
            }
        };
        let setter = quote! {
            #(#attrs)*
            #[doc = #doc_set]
            #[inline]
            pub fn #set(&mut self, value: #ty) {
                if let ::core::option::Option::Some(slot) = #rt::slot_at(self.slots, #index) {
                    self.map.set::<#ty>(slot, value);
                }
            }
        };
        let get_mut = quote! {
            #(#attrs)*
            #[doc = #doc_mut]
            #[inline]
            pub fn #get_mut(&mut self) -> ::core::option::Option<&mut #ty> {
                let slot = #rt::slot_at(self.slots, #index)?;
                self.map.get_mut::<#ty>(slot)
            }
        };
        // The bound is written for any lifetime so that it is checked where
        // the method is called, not where it is generated: a key whose type
        // has no `Default` simply has no usable method.
        let or_default = quote! {
            #(#attrs)*
            #[doc = #doc_or_default]
            #[inline]
            pub fn #or_default(&mut self) -> ::core::option::Option<&mut #ty>
            where
                for<'__d> #ty: ::core::default::Default,
            {
                let slot = #rt::slot_at(self.slots, #index)?;
                self.map.get_or_insert_default::<#ty>(slot)
            }
        };
        let doc_required = format!("The value of `{key_str}`, which the plan checks prove is there.");
        let required = quote! {
            #(#attrs)*
            #[doc = #doc_required]
            #[inline]
            pub fn #key(&self) -> &#ty {
                #rt::required::<#ty>(self.map, self.slots, #index, #key_str)
            }
        };
        let eraser = quote! {
            #(#attrs)*
            #[doc = #doc_erase]
            #[inline]
            pub fn #erase(&mut self) {
                if let ::core::option::Option::Some(slot) = #rt::slot_at(self.slots, #index) {
                    self.map.erase(slot);
                }
            }
        };
        match access {
            Access::Read => methods.push(required),
            Access::ReadOpt => methods.push(getter),
            Access::Engraved | Access::Tentative => {
                methods.extend([getter, setter, get_mut, or_default]);
            }
            Access::Erased => methods.extend([getter, eraser]),
        }
    }

    let has_doc = attrs.iter().any(|a| a.path().is_ident("doc"));
    let default_doc = (!has_doc).then(|| {
        let text = format!("Data contract `{name}`: a typed view of the request map.");
        quote!(#[doc = #text])
    });
    Ok(quote! {
        #(#attrs)*
        #default_doc
        #vis struct #name<#lt> {
            map: &#lt mut #rt::RequestMap,
            slots: &#lt [#rt::Slot],
        }

        impl<#lt> ::core::fmt::Debug for #name<#lt> {
            fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                f.debug_struct(::core::stringify!(#name)).field("slots", &self.slots).finish()
            }
        }

        const _: () = { #(#asserts)* };

        impl<#lt> #rt::Interface<#lt> for #name<#lt> {
            const CONTRACT: &'static [#rt::KeySpec] = &[#(#specs),*];

            fn bind(map: &#lt mut #rt::RequestMap, slots: &#lt [#rt::Slot]) -> Self {
                #name { map, slots }
            }
        }

        #[allow(dead_code)]
        impl<#lt> #name<#lt> {
            #(#methods)*
        }
    })
}

/// Declare a module's data contract and generate its typed accessors.
///
/// See the crate documentation for the syntax.
#[proc_macro]
pub fn interface(input: TokenStream) -> TokenStream {
    match syn::parse::<InterfaceDef>(input).and_then(expand) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}
