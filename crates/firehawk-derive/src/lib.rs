mod subscription;

use proc_macro::TokenStream;
use proc_macro2::TokenStream as Tokens;
use quote::{format_ident, quote};
use syn::{
    Attribute, Data, DeriveInput, Fields, Ident, LitStr, Path, Token, Type, bracketed,
    parse_macro_input,
};

#[proc_macro_derive(Schema, attributes(firehawk))]
pub fn derive_schema(input: TokenStream) -> TokenStream {
    expand(parse_macro_input!(input as DeriveInput))
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

struct Options {
    name: LitStr,
    id: Type,
    serde: bool,
    channels: Vec<Vec<Ident>>,
    subscriptions: bool,
}

struct Field {
    name: Ident,
    ty: Type,
    immutable: bool,
    channel: bool,
    create_with: Option<Path>,
    project: bool,
}

fn options(attrs: &[Attribute], name: &Ident) -> syn::Result<Options> {
    let mut service_name = None;
    let mut id = None;
    let mut serde = false;
    let mut channels = Vec::new();
    let mut subscriptions = false;
    for attr in attrs {
        if attr.path().is_ident("serde") {
            return Err(syn::Error::new_spanned(
                attr,
                "custom serde schema attributes are not supported",
            ));
        }
        if !attr.path().is_ident("firehawk") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("name") && service_name.is_none() {
                service_name = Some(meta.value()?.parse::<LitStr>()?);
            } else if meta.path.is_ident("id") && id.is_none() {
                id = Some(meta.value()?.parse::<Type>()?);
            } else if meta.path.is_ident("serde") && !serde {
                serde = true;
            } else if meta.path.is_ident("subscriptions") && !subscriptions {
                subscriptions = true;
            } else if meta.path.is_ident("channel") {
                let content;
                let value = meta.value()?;
                bracketed!(content in value);
                let names =
                    content.parse_terminated(syn::parse::ParseBuffer::parse::<Ident>, Token![,])?;
                if names.len() < 2 {
                    return Err(meta.error("compound channels require at least two fields"));
                }
                channels.push(names.into_iter().collect());
            } else {
                return Err(meta.error("unknown or duplicate schema option"));
            }
            Ok(())
        })?;
    }
    let service_name = service_name
        .ok_or_else(|| syn::Error::new_spanned(name, "missing firehawk(name = \"...\")"))?;
    if service_name.value().is_empty() {
        return Err(syn::Error::new_spanned(
            &service_name,
            "service name must not be empty",
        ));
    }
    Ok(Options {
        name: service_name,
        id: id.ok_or_else(|| syn::Error::new_spanned(name, "missing firehawk(id = Type)"))?,
        serde,
        channels,
        subscriptions,
    })
}

fn field(input: syn::Field) -> syn::Result<Field> {
    let name = input
        .ident
        .ok_or_else(|| syn::Error::new_spanned(&input.ty, "expected named field"))?;
    let mut immutable = false;
    let mut channel = false;
    let mut create_with = None;
    let mut project = false;
    for attr in &input.attrs {
        if attr.path().is_ident("serde")
            || attr.path().is_ident("cfg")
            || attr.path().is_ident("cfg_attr")
        {
            return Err(syn::Error::new_spanned(
                attr,
                "custom serde or conditional field attributes are not supported",
            ));
        }
        if !attr.path().is_ident("firehawk") {
            continue;
        }
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("immutable") && !immutable {
                immutable = true;
            } else if meta.path.is_ident("channel") && !channel {
                channel = true;
            } else if meta.path.is_ident("project") && !project {
                project = true;
            } else if meta.path.is_ident("create_with") && create_with.is_none() {
                create_with = Some(meta.value()?.parse::<Path>()?);
            } else {
                return Err(meta.error("unknown or duplicate field option"));
            }
            Ok(())
        })?;
    }
    if channel && !immutable {
        return Err(syn::Error::new_spanned(
            &name,
            "subscription channels must be immutable",
        ));
    }
    Ok(Field {
        name,
        ty: input.ty,
        immutable,
        channel,
        create_with,
        project,
    })
}

fn resolve_channels(
    fields: &mut [Field],
    compound: Vec<Vec<Ident>>,
) -> syn::Result<Vec<Vec<Ident>>> {
    let mut channels: Vec<Vec<Ident>> = fields
        .iter()
        .filter(|field| field.channel)
        .map(|field| vec![field.name.clone()])
        .collect();
    for names in compound {
        let mut channel = Vec::new();
        for name in names {
            let Some(field) = fields.iter_mut().find(|field| field.name == name) else {
                return Err(syn::Error::new_spanned(name, "unknown channel field"));
            };
            if !field.immutable {
                return Err(syn::Error::new_spanned(
                    name,
                    "subscription channels must be immutable",
                ));
            }
            if channel.contains(&name) {
                return Err(syn::Error::new_spanned(
                    &field.name,
                    "duplicate field in channel",
                ));
            }
            field.channel = true;
            channel.push(name);
        }
        if channels.contains(&channel) {
            return Err(syn::Error::new(
                proc_macro2::Span::call_site(),
                "duplicate channel declaration",
            ));
        }
        channels.push(channel);
    }
    Ok(channels)
}

fn wire_attributes(enabled: bool, kind: InputKind) -> Tokens {
    if !enabled {
        return Tokens::new();
    }
    match kind {
        InputKind::Create | InputKind::Update => {
            quote! { #[serde(deserialize_with = "::firehawk::__private::deserialize_required")] }
        }
        InputKind::Patch => {
            quote! { #[serde(default, skip_serializing_if = "::firehawk::Patch::is_unchanged")] }
        }
        InputKind::Filter => {
            quote! { #[serde(default, skip_serializing_if = "::core::option::Option::is_none", deserialize_with = "::firehawk::__private::deserialize_present")] }
        }
    }
}

#[derive(Clone, Copy)]
enum InputKind {
    Create,
    Update,
    Patch,
    Filter,
}

fn input_fields(fields: &[Field], kind: InputKind, serde: bool) -> Vec<Tokens> {
    let attr = wire_attributes(serde, kind);
    fields
        .iter()
        .filter(|field| match kind {
            InputKind::Create => field.create_with.is_none(),
            InputKind::Update | InputKind::Patch => !field.immutable,
            InputKind::Filter => field.channel,
        })
        .map(|field| {
            let name = &field.name;
            let ty = &field.ty;
            let ty = match kind {
                InputKind::Create | InputKind::Update => quote! { #ty },
                InputKind::Patch => quote! { ::firehawk::Patch<#ty> },
                InputKind::Filter => quote! { ::core::option::Option<#ty> },
            };
            quote! { #attr pub #name: #ty }
        })
        .collect()
}

fn schema_fields(data: Data, name: &Ident) -> syn::Result<Vec<Field>> {
    let Data::Struct(data) = data else {
        return Err(syn::Error::new_spanned(
            name,
            "Schema requires a named struct",
        ));
    };
    let Fields::Named(fields) = data.fields else {
        return Err(syn::Error::new_spanned(
            name,
            "Schema requires named fields",
        ));
    };
    fields.named.into_iter().map(field).collect()
}

fn expand(input: DeriveInput) -> syn::Result<Tokens> {
    let name = input.ident;
    let vis = input.vis;
    if !input.generics.params.is_empty() || input.generics.where_clause.is_some() {
        return Err(syn::Error::new_spanned(
            name,
            "generic schemas are not supported",
        ));
    }
    let Options {
        name: service_name,
        id,
        serde,
        channels,
        subscriptions,
    } = options(&input.attrs, &name)?;
    let mut fields = schema_fields(input.data, &name)?;
    let channels = resolve_channels(&mut fields, channels)?;

    let create = format_ident!("{}Create", name);
    let update = format_ident!("{}Update", name);
    let patch = format_ident!("{}Patch", name);
    let filter = format_ident!("{}Filter", name);
    if !subscriptions && let Some(field) = fields.iter().find(|field| field.project) {
        return Err(syn::Error::new_spanned(
            &field.name,
            "project requires subscriptions",
        ));
    }
    let subscription = subscriptions
        .then(|| subscription::expand(&name, &vis, &id, &filter, &fields, &channels, serde))
        .transpose()?;
    let channels = channels.iter().map(|fields| {
        let fields = fields.iter().map(spelling);
        quote! { &[#(#fields,)*] }
    });
    let create_fields = input_fields(&fields, InputKind::Create, serde);
    let update_fields = input_fields(&fields, InputKind::Update, serde);
    let patch_fields = input_fields(&fields, InputKind::Patch, serde);
    let filter_fields = input_fields(&fields, InputKind::Filter, serde);
    let serde_derive = serde.then(|| quote! {
        #[derive(::firehawk::__private::serde::Serialize, ::firehawk::__private::serde::Deserialize)]
        #[serde(crate = "::firehawk::__private::serde", deny_unknown_fields)]
    });
    let create_values = fields.iter().map(|field| {
        let name = &field.name;
        field.create_with.as_ref().map_or_else(
            || quote! { #name: input.#name },
            |path| quote! { #name: #path() },
        )
    });
    let discard_create = create_fields.is_empty().then(|| quote! { let _ = input; });
    let mutables = fields
        .iter()
        .filter(|field| !field.immutable)
        .map(|field| spelling(&field.name));
    let metadata = fields.iter().map(field_metadata);
    let patch_defaults = fields.iter().filter(|field| !field.immutable).map(|field| {
        let name = &field.name;
        quote! { #name: ::firehawk::Patch::Unchanged }
    });
    let filter_defaults = fields.iter().filter(|field| field.channel).map(|field| {
        let name = &field.name;
        quote! { #name: ::core::option::Option::None }
    });
    Ok(quote! {
        #subscription
        #serde_derive #vis struct #create { #(#create_fields,)* }
        #serde_derive #vis struct #update { #(#update_fields,)* }
        #serde_derive #vis struct #patch { #(#patch_fields,)* }
        #serde_derive #vis struct #filter { #(#filter_fields,)* }
        impl ::core::default::Default for #patch {
            fn default() -> Self { Self { #(#patch_defaults,)* } }
        }
        impl ::core::default::Default for #filter {
            fn default() -> Self { Self { #(#filter_defaults,)* } }
        }
        impl ::firehawk::Schema for #name {
            type Id = #id;
            type Create = #create;
            type Update = #update;
            type Patch = #patch;
            type Filter = #filter;
            const METADATA: ::firehawk::SchemaMetadata = ::firehawk::SchemaMetadata {
                name: #service_name,
                id_type: ::core::stringify!(#id),
                fields: &[#(#metadata,)*],
                channels: &[#(#channels,)*],
            };
            const MUTABLE_FIELDS: &'static [&'static str] = &[#(#mutables,)*];
            fn create_data(input: Self::Create) -> Self {
                #discard_create
                Self { #(#create_values,)* }
            }
        }
    })
}

fn field_metadata(field: &Field) -> Tokens {
    let name = spelling(&field.name);
    let ty = &field.ty;
    let immutable = field.immutable;
    let channel = field.channel;
    let supplied = field.create_with.is_none();
    quote! {
        ::firehawk::FieldMetadata {
            name: #name,
            rust_type: ::core::stringify!(#ty),
            immutable: #immutable,
            supplied_on_create: #supplied,
            channel: #channel,
        }
    }
}

fn spelling(name: &Ident) -> String {
    use syn::ext::IdentExt;
    name.unraw().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::parse_quote;

    #[test]
    fn invalid_compound_channels_produce_explicit_diagnostics() {
        let duplicate: DeriveInput = parse_quote! {
            #[firehawk(name = "cats", id = String, channel = [owner, owner])]
            struct Cat { #[firehawk(immutable)] owner: String }
        };
        let unknown: DeriveInput = parse_quote! {
            #[firehawk(name = "cats", id = String, channel = [owner, missing])]
            struct Cat { #[firehawk(immutable)] owner: String }
        };
        let mutable: DeriveInput = parse_quote! {
            #[firehawk(name = "cats", id = String, channel = [owner, name])]
            struct Cat { #[firehawk(immutable)] owner: String, name: String }
        };
        for (input, diagnostic) in [
            (duplicate, "duplicate field in channel"),
            (unknown, "unknown channel field"),
            (mutable, "subscription channels must be immutable"),
        ] {
            assert_eq!(
                expand(input).expect_err("invalid declaration").to_string(),
                diagnostic
            );
        }
    }
    #[test]
    fn projection_requires_opt_in_and_channel_names_must_be_distinct() {
        let missing_opt_in: DeriveInput = parse_quote! {
            #[firehawk(name = "cats", id = String)]
            struct Cat { #[firehawk(project)] name: String }
        };
        let colliding: DeriveInput = parse_quote! {
            #[firehawk(name = "cats", id = String, subscriptions, channel = [owner, room])]
            struct Cat {
                #[firehawk(immutable)] owner: String,
                #[firehawk(immutable)] room: String,
                #[firehawk(immutable, channel)] owner_and_room: String,
            }
        };
        for (input, diagnostic) in [
            (missing_opt_in, "project requires subscriptions"),
            (colliding, "subscription channel names collide"),
        ] {
            assert_eq!(
                expand(input).expect_err("invalid declaration").to_string(),
                diagnostic
            );
        }
    }
}
