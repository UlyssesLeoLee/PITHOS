//! Derive macro for `polydb_client::row::FromRow`.

use proc_macro::TokenStream;
use quote::{quote, ToTokens};
use syn::punctuated::Punctuated;
use syn::{parse_macro_input, Attribute, LitStr, Meta, Token};

/// Derive `FromRow` for a struct.
///
/// Fields map to result columns positionally. Supported field attributes:
///
/// - `#[polydb(rename = "column")]` — read the column by name instead of by
///   position.
/// - `#[polydb(skip)]` — do not read a column; use `Default::default()`.
/// - `#[polydb(default)]` — use `Default::default()` when the column is
///   missing or SQL NULL.
#[proc_macro_derive(FromRow, attributes(polydb))]
pub fn derive_from_row(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as syn::DeriveInput);
    let name = &input.ident;
    let (fields, is_named) = match &input.data {
        syn::Data::Struct(data) => match &data.fields {
            syn::Fields::Named(f) => (&f.named, true),
            syn::Fields::Unnamed(f) => (&f.unnamed, false),
            syn::Fields::Unit => {
                return syn::Error::new_spanned(name, "FromRow cannot be derived for unit structs")
                    .to_compile_error()
                    .into();
            }
        },
        _ => {
            return syn::Error::new_spanned(name, "FromRow can only be derived for structs")
                .to_compile_error()
                .into();
        }
    };

    let mut field_inits = Vec::new();
    let mut idents = Vec::new();
    let mut column_index = 0usize;

    for (i, field) in fields.iter().enumerate() {
        let ident = field.ident.clone().unwrap_or_else(|| {
            syn::Ident::new(&format!("field_{i}"), proc_macro2::Span::call_site())
        });
        let attrs = match field_attrs(&field.attrs) {
            Ok(attrs) => attrs,
            Err(e) => return e.to_compile_error().into(),
        };

        if attrs.skip {
            field_inits.push(quote! {
                let #ident = Default::default();
            });
            column_index += 1;
        } else if let Some(column_name) = attrs.rename {
            field_inits.push(quote! {
                let #ident = row.get_by_name(#column_name)?;
            });
            column_index += 1;
        } else if attrs.default {
            let idx = column_index;
            field_inits.push(quote! {
                let #ident = if #idx < row.len() {
                    row.try_get(#idx)?.unwrap_or_default()
                } else {
                    Default::default()
                };
            });
            column_index += 1;
        } else {
            let idx = column_index;
            field_inits.push(quote! {
                let #ident = row.get(#idx)?;
            });
            column_index += 1;
        }
        idents.push(ident);
    }

    let constructor = if is_named {
        quote! { Ok(Self { #(#idents),* }) }
    } else {
        quote! { Ok(Self(#(#idents),*)) }
    };

    let expanded = quote! {
        impl polydb_client::row::FromRow for #name {
            fn from_row(row: &polydb_client::row::Row) -> polydb_client::Result<Self> {
                #(#field_inits)*
                #constructor
            }
        }

        impl TryFrom<polydb_client::row::Row> for #name {
            type Error = polydb_client::Error;

            fn try_from(row: polydb_client::row::Row) -> polydb_client::Result<Self> {
                <Self as polydb_client::row::FromRow>::from_row(&row)
            }
        }
    };

    TokenStream::from(expanded)
}

#[derive(Default)]
struct FieldAttrs {
    skip: bool,
    default: bool,
    rename: Option<String>,
}

fn field_attrs(attrs: &[Attribute]) -> syn::Result<FieldAttrs> {
    let mut out = FieldAttrs::default();
    for attr in attrs {
        if !attr.path().is_ident("polydb") {
            continue;
        }
        let nested = attr.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?;
        for meta in nested {
            match meta {
                Meta::Path(path) if path.is_ident("skip") => out.skip = true,
                Meta::Path(path) if path.is_ident("default") => out.default = true,
                Meta::NameValue(nv) if nv.path.is_ident("rename") => {
                    let lit = syn::parse2::<LitStr>(nv.value.to_token_stream())?;
                    out.rename = Some(lit.value());
                }
                other => {
                    return Err(syn::Error::new_spanned(
                        other.to_token_stream(),
                        "unknown #[polydb(...)] attribute (expected skip, default, or rename = \"...\")",
                    ));
                }
            }
        }
    }
    Ok(out)
}
