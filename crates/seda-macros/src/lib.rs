use proc_macro::TokenStream;
use quote::{format_ident, quote};
use seda_path::Pattern;
use syn::{
    FieldsNamed, Ident, LitStr, Token, Visibility,
    parse::{Parse, ParseStream},
    parse_macro_input,
};

struct Declaration {
    facade: Ident,
    visibility: Visibility,
    name: Ident,
    method: Ident,
    path: LitStr,
    fields: FieldsNamed,
}

impl Parse for Declaration {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let facade = input.parse()?;
        input.parse::<Token![,]>()?;
        let visibility = input.parse()?;
        let name = input.parse()?;
        input.parse::<Token![,]>()?;
        let method = input.parse()?;
        input.parse::<Token![,]>()?;
        let path = input.parse()?;
        input.parse::<Token![,]>()?;
        let fields = input.parse()?;
        input.parse::<Option<Token![,]>>()?;
        Ok(Self {
            facade,
            visibility,
            name,
            method,
            path,
            fields,
        })
    }
}

#[proc_macro]
pub fn route(input: TokenStream) -> TokenStream {
    let declaration = parse_macro_input!(input as Declaration);
    expand(declaration).unwrap_or_else(|err| err.into_compile_error().into())
}

fn expand(declaration: Declaration) -> syn::Result<TokenStream> {
    let Declaration {
        facade,
        visibility,
        name,
        method,
        path,
        mut fields,
    } = declaration;
    let pattern = Pattern::parse(&path.value()).map_err(|err| syn::Error::new(path.span(), err))?;
    let captures = pattern
        .names()
        .map(|name| {
            syn::parse_str::<Ident>(name)
                .map_err(|_| syn::Error::new(path.span(), "capture must be a Rust identifier"))
        })
        .collect::<syn::Result<Vec<_>>>()?;
    let indices = 0..captures.len();
    let mut stem = String::new();
    for word in name.to_string().split('_') {
        let mut chars = word.chars();
        if let Some(first) = chars.next() {
            stem.extend(first.to_uppercase());
            stem.push_str(&chars.as_str().to_lowercase());
        }
    }
    let params = format_ident!("{}Params", stem);
    for field in &mut fields.named {
        field.vis = visibility.clone();
    }
    Ok(quote! {
        #visibility struct #params #fields

        #visibility static #name: ::std::sync::LazyLock<#facade::Route<#params>> =
            ::std::sync::LazyLock::new(|| {
                #facade::Route::new(#facade::Method::#method, #path, #facade::Codec::<#params> {
                    decode: |_values| Some(#params {
                        #(#captures: _values.get(#indices)?.parse().ok()?,)*
                    }),
                    encode: |_params| ::std::vec![#(_params.#captures.to_string()),*],
                }).expect("pattern validated by route!")
            });
    }
    .into())
}
