use proc_macro::TokenStream;
use quote::quote;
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
    let Declaration {
        facade,
        visibility,
        name,
        method,
        path,
        fields,
    } = parse_macro_input!(input as Declaration);
    let mut stem = String::new();
    for word in name.to_string().split('_') {
        let mut chars = word.chars();
        if let Some(first) = chars.next() {
            stem.extend(first.to_uppercase());
            stem.push_str(&chars.as_str().to_lowercase());
        }
    }
    let Ok(mut params) = syn::parse_str::<Ident>(&format!("{stem}Params")) else {
        return syn::Error::new(name.span(), "invalid generated parameter name")
            .into_compile_error()
            .into();
    };
    params.set_span(name.span());
    quote! {
        #facade::route!(#visibility #name, #method, #path, #params #fields);
    }
    .into()
}
