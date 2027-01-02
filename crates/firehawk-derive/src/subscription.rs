use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{Ident, Type, Visibility};

use crate::{Field, spelling};

pub fn expand(
    name: &Ident,
    vis: &Visibility,
    id: &Type,
    filter: &Ident,
    fields: &[Field],
    channels: &[Vec<Ident>],
    serde: bool,
) -> syn::Result<TokenStream> {
    let channel = format_ident!("{name}Channel");
    let mut variants = Vec::new();
    let mut filter_arms = Vec::new();
    let mut match_arms = Vec::new();
    let mut names = std::collections::HashSet::new();
    let required_key = serde.then(|| {
        quote! { #[serde(deserialize_with = "::firehawk::__private::deserialize_required")] }
    });
    for keys in channels {
        let variant_name = keys.iter().map(pascal_case).collect::<Vec<_>>().join("And");
        let variant = format_ident!("By{variant_name}");
        if !names.insert(variant.to_string()) {
            return Err(syn::Error::new_spanned(
                variant,
                "subscription channel names collide",
            ));
        }
        let types = keys
            .iter()
            .filter_map(|key| fields.iter().find(|field| &field.name == key))
            .map(|field| &field.ty);
        let bindings: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(index, _)| format_ident!("key_{index}"))
            .collect();
        let missing = fields
            .iter()
            .filter(|field| field.channel && !keys.contains(&field.name))
            .map(|field| &field.name);
        let key_fields = keys
            .iter()
            .zip(types)
            .map(|(key, ty)| quote! { #required_key #key: #ty });
        variants.push(quote! { #variant { #(#key_fields,)* } });
        filter_arms.push(quote! {
            Self::#variant { #(#keys: #bindings,)* } => ::firehawk::SubscriptionScope::Filter(
                #filter {
                    #(#keys: ::core::option::Option::Some(#bindings.clone()),)*
                    #(#missing: ::core::option::Option::None,)*
                }
            )
        });
        let checks = bindings
            .iter()
            .zip(keys)
            .map(|(binding, key)| quote! { #binding == &record.data.#key });
        match_arms.push(quote! {
            Self::#variant { #(#keys: #bindings,)* } => #(#checks)&&*
        });
    }

    let wire = wire_input(serde);
    let channel_tag = serde
        .then(|| quote! { #[serde(tag = "channel", content = "key", rename_all = "snake_case")] });
    let projection = projection_types(name, vis, &channel, fields, serde);
    Ok(quote! {
        #wire
        #channel_tag
        #vis enum #channel {
            All,
            Id { #required_key id: #id },
            #(#variants,)*
        }

        impl ::firehawk::SubscriptionChannel<#name> for #channel {
            fn scope(&self) -> ::firehawk::SubscriptionScope<'_, #name> {
                match self {
                    Self::All => ::firehawk::SubscriptionScope::Filter(::core::default::Default::default()),
                    Self::Id { id } => ::firehawk::SubscriptionScope::Id(id),
                    #(#filter_arms,)*
                }
            }

            fn matches(&self, record: &::firehawk::Record<#id, #name>) -> bool {
                match self {
                    Self::All => true,
                    Self::Id { id } => id == &record.id,
                    #(#match_arms,)*
                }
            }
        }

        #projection
    })
}

fn projection_types(
    name: &Ident,
    vis: &Visibility,
    channel: &Ident,
    fields: &[Field],
    serde: bool,
) -> TokenStream {
    let projection = format_ident!("{name}Projection");
    let projected = format_ident!("{name}Projected");
    let visible: Vec<_> = fields.iter().filter(|field| field.project).collect();
    let selection_fields = visible.iter().map(|field| &field.name);
    let projectable_fields = visible.iter().map(|field| spelling(&field.name));
    let output_fields = visible.iter().map(|field| {
        let name = &field.name;
        let ty = &field.ty;
        let omit = serde
            .then(|| quote! { #[serde(skip_serializing_if = "::core::option::Option::is_none")] });
        quote! { #omit pub #name: ::core::option::Option<#ty> }
    });
    let projection_values = visible.iter().map(|field| {
        let name = &field.name;
        quote! { #name: selection.#name.then(|| self.#name.clone()) }
    });
    let unused_selection = visible.is_empty().then(|| quote! { let _ = selection; });
    let wire = wire_input(serde && !visible.is_empty());
    let selection_defaults = (serde && !visible.is_empty()).then(|| quote! { #[serde(default)] });
    let empty_input = (serde && visible.is_empty()).then(|| {
        quote! {
            #[derive(::firehawk::__private::serde::Serialize)]
            #[serde(crate = "::firehawk::__private::serde")]
        }
    });
    let deserialize_empty = (serde && visible.is_empty()).then(|| {
        quote! {
            impl<'de> ::firehawk::__private::serde::Deserialize<'de> for #projection {
                fn deserialize<D: ::firehawk::__private::serde::Deserializer<'de>>(
                    deserializer: D
                ) -> ::core::result::Result<Self, D::Error> {
                    ::firehawk::__private::deserialize_empty_projection(deserializer)?;
                    Ok(Self {})
                }
            }
        }
    });
    let output_wire = serde.then(|| {
        quote! {
            #[derive(::firehawk::__private::serde::Serialize)]
            #[serde(crate = "::firehawk::__private::serde")]
        }
    });
    quote! {
        #wire
        #empty_input
        #selection_defaults
        #[derive(Clone, Copy, Default)]
        #vis struct #projection { #(pub #selection_fields: bool,)* }
        #deserialize_empty

        #output_wire
        #vis struct #projected { #(#output_fields,)* }

        impl ::firehawk::SubscriptionSchema for #name {
            type Channel = #channel;
            type Projection = #projection;
            type Projected = #projected;

            const PROJECTABLE_FIELDS: &'static [&'static str] = &[#(#projectable_fields,)*];

            fn project(&self, selection: &#projection) -> #projected {
                #unused_selection
                #projected { #(#projection_values,)* }
            }
        }
    }
}

fn wire_input(serde: bool) -> Option<TokenStream> {
    serde.then(|| quote! {
        #[derive(::firehawk::__private::serde::Serialize, ::firehawk::__private::serde::Deserialize)]
        #[serde(crate = "::firehawk::__private::serde", deny_unknown_fields)]
    })
}

fn pascal_case(name: &Ident) -> String {
    spelling(name)
        .split('_')
        .filter_map(|part| {
            let mut chars = part.chars();
            Some(
                chars
                    .next()?
                    .to_uppercase()
                    .chain(chars)
                    .collect::<String>(),
            )
        })
        .collect()
}
