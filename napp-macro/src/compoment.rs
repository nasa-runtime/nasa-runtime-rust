use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote, quote_spanned};
use syn::{
    parse::Parser, punctuated::Punctuated, spanned::Spanned, visit_mut::VisitMut, Attribute,
    Fields, GenericArgument, Ident, ItemStruct, LitBool, LitStr, Meta, Path, PathArguments, Token,
    Type,
};

/// 业务作用：从组件声明生成依赖描述与受管构造器，保持调用方路径的解析作用域。
///
/// 参数说明：
/// - `args`：组件名称、构造工厂和启用条件的属性参数。
/// - `item`：调用方声明的带名称字段的组件类型。
///
/// 返回：组件声明及其链接期登记代码；属性、类型或字段规格无效时返回编译诊断。
pub(super) fn expand(args: TokenStream, mut item: ItemStruct) -> syn::Result<TokenStream> {
    if !item.generics.params.is_empty() || item.generics.where_clause.is_some() {
        return Err(syn::Error::new_spanned(
            &item.generics,
            "compoment requires a non-generic struct",
        ));
    }

    let mut name = None;
    let mut factory = None;
    let mut condition = None;
    let parser = syn::meta::parser(|meta| {
        if meta.path.is_ident("name") && name.is_none() {
            name = Some(parse_name(meta.value()?.parse()?)?);
        } else if meta.path.is_ident("factory") && factory.is_none() {
            factory = Some(meta.value()?.parse::<Path>()?);
        } else if meta.path.is_ident("enabled_if") && condition.is_none() {
            condition = Some(meta.value()?.parse::<Path>()?);
        } else {
            return Err(meta.error("unknown or repeated compoment argument"));
        }
        Ok(())
    });
    parser.parse2(args)?;

    let ident = &item.ident;
    let runtime = nasa_macro_support::runtime_root("application", "napp")
        .map_err(|message| syn::Error::new(ident.span(), message))?;
    let attrs = guards(&item.attrs)?;
    let Fields::Named(fields) = &mut item.fields else {
        return Err(syn::Error::new_spanned(
            &item.fields,
            "compoment requires named fields",
        ));
    };

    let inputs = Ident::new("__napp_inputs", Span::mixed_site());
    let result = Ident::new("__napp_result", Span::mixed_site());
    let mut metadata = Vec::new();
    let mut reads = Vec::new();
    let mut members = Vec::new();
    let mut parameters = Vec::new();

    for (index, field) in fields.named.iter_mut().enumerate() {
        let field_ident = field.ident.as_ref().expect("named field");
        let attrs = guards(&field.attrs)?;
        // #[resource] 只描述字段所需的资源键，由宿主完成登记与读取。字段规则和内置组件类型见 compoment 的公开文档。
        let mut markers = field
            .attrs
            .iter()
            .filter(|attr| attr.path().is_ident("resource"));
        let marker = markers.next();
        if let Some(duplicate) = markers.next() {
            return Err(syn::Error::new_spanned(
                duplicate,
                "repeated resource marker",
            ));
        }
        let Some(marker) = marker else {
            members.push(quote!(#(#attrs)* #field_ident: ::core::default::Default::default()));
            continue;
        };

        let mut qualifier = None;
        let mut required = None;
        match &marker.meta {
            Meta::Path(_) => {}
            Meta::List(_) => marker.parse_nested_meta(|meta| {
                if meta.path.is_ident("name") && qualifier.is_none() {
                    qualifier = Some(parse_name(meta.value()?.parse()?)?);
                } else if meta.path.is_ident("required") && required.is_none() {
                    required = Some(meta.value()?.parse::<LitBool>()?.value);
                } else {
                    return Err(meta.error("unknown or repeated resource argument"));
                }
                Ok(())
            })?,
            _ => {
                return Err(syn::Error::new_spanned(
                    marker,
                    "expected #[resource] or #[resource(...)]",
                ));
            }
        }
        field.attrs.retain(|attr| !attr.path().is_ident("resource"));

        let mut field_ty = field.ty.clone();
        ReplaceSelf(ident).visit_type_mut(&mut field_ty);
        let required = required.unwrap_or(true);
        let query_ty = match (required, option_inner(&field_ty)) {
            (true, None) => &field_ty,
            (false, Some(inner)) if option_inner(inner).is_none() => inner,
            _ => {
                return Err(syn::Error::new_spanned(
                    &field.ty,
                    "optional resources require exactly one outer Option<T> and required = false",
                ));
            }
        };
        let operation = if required {
            format_ident!("required")
        } else {
            format_ident!("optional")
        };
        let label = LitStr::new(&field_ident.to_string(), field_ident.span());
        let qualifier = optional_tokens(qualifier);
        let temp = format_ident!("__napp_field_{index}", span = Span::mixed_site());
        metadata.push(quote_spanned!(field.ty.span()=>
            #(#attrs)* #runtime::DiField::#operation::<#query_ty>(#label, #qualifier)
        ));
        reads.push(quote_spanned!(field.ty.span()=>
            #(#attrs)* let #temp: #field_ty = #inputs.#operation::<#query_ty>(#label).await?;
        ));
        parameters.push(quote!(#(#attrs)* #temp));
        members.push(quote!(#(#attrs)* #field_ident: #temp));
    }

    let condition = optional_tokens(condition);
    let name = optional_tokens(name);
    let make_value = if let Some(factory) = factory {
        quote! {
            let #result: #runtime::ApplicationResult<#ident> = #factory(#(#parameters),*).await;
            #result?
        }
    } else {
        quote!(#ident { #(#members),* })
    };
    // 在组件的 trait 实现内解析调用方路径；链接项的名称只在另一个块内可见。
    Ok(quote! {
        #item

        #(#attrs)*
        impl #runtime::__private::__CompomentDeclared for #ident {
            const DESCRIPTOR: #runtime::DiDescriptor = #runtime::DiDescriptor::__new(
                ::core::concat!(::core::env!("CARGO_PKG_NAME"), "@", ::core::env!("CARGO_PKG_VERSION"),
                    "::", ::core::module_path!(), "::", ::core::stringify!(#ident)),
                ::core::concat!(::core::file!(), ":", ::core::line!(), ":", ::core::column!()),
                #runtime::DiKeySpec::of::<::std::sync::Arc<#ident>>(#name),
                &[#(#metadata),*],
                #condition,
                |#inputs| ::std::boxed::Box::pin(async move {
                    #(#reads)*
                    let #result = { #make_value };
                    ::core::result::Result::Ok(#runtime::DiOutput::new(::std::sync::Arc::new(#result)))
                }),
            );
        }

        #(#attrs)*
        const _: () = {
            #[#runtime::__private::linkme::distributed_slice(#runtime::COLLECTED_COMPONENTS)]
            #[linkme(crate = #runtime::__private::linkme)]
            static DESCRIPTOR: #runtime::DiDescriptor =
                <#ident as #runtime::__private::__CompomentDeclared>::DESCRIPTOR;
        };
    })
}

fn parse_name(value: LitStr) -> syn::Result<LitStr> {
    let literal = value.value();
    let trimmed = literal.trim();
    if trimmed.is_empty() {
        return Err(syn::Error::new_spanned(
            value,
            "resource name must not be blank",
        ));
    }
    Ok(LitStr::new(trimmed, value.span()))
}

fn optional_tokens(value: Option<impl quote::ToTokens>) -> TokenStream {
    match value {
        Some(value) => quote!(::core::option::Option::Some(#value)),
        None => quote!(::core::option::Option::None),
    }
}

fn option_inner(mut ty: &Type) -> Option<&Type> {
    loop {
        ty = match ty {
            Type::Paren(paren) => &paren.elem,
            Type::Group(group) => &group.elem,
            _ => break,
        };
    }
    let Type::Path(path) = ty else {
        return None;
    };
    if path.qself.is_some() {
        return None;
    }
    let segments: Vec<_> = path.path.segments.iter().collect();
    let option = match segments.as_slice() {
        [option] if option.ident == "Option" => *option,
        [root, module, option]
            if (root.ident == "std" || root.ident == "core")
                && module.ident == "option"
                && option.ident == "Option" =>
        {
            *option
        }
        _ => return None,
    };
    let PathArguments::AngleBracketed(arguments) = &option.arguments else {
        return None;
    };
    match (arguments.args.len(), arguments.args.first()) {
        (1, Some(GenericArgument::Type(inner))) => Some(inner),
        _ => None,
    }
}

struct ReplaceSelf<'a>(&'a Ident);

impl VisitMut for ReplaceSelf<'_> {
    fn visit_path_mut(&mut self, path: &mut Path) {
        if path.leading_colon.is_none() {
            if let Some(first) = path.segments.first_mut() {
                if first.ident == "Self" {
                    first.ident = self.0.clone();
                }
            }
        }
        syn::visit_mut::visit_path_mut(self, path);
    }
}

fn guards(attrs: &[Attribute]) -> syn::Result<Vec<Attribute>> {
    fn visit(
        meta: &Meta,
        predicates: &mut Vec<TokenStream>,
        result: &mut Vec<Attribute>,
    ) -> syn::Result<()> {
        if meta.path().is_ident("resource") && !predicates.is_empty() {
            return Err(syn::Error::new_spanned(
                meta,
                "put #[resource] directly on a #[cfg] field",
            ));
        }
        let Meta::List(list) = meta else {
            return Ok(());
        };
        if list.path.is_ident("cfg") {
            let predicate = &list.tokens;
            let guard = if predicates.is_empty() {
                quote!(#predicate)
            } else {
                quote!(any(not(all(#(#predicates),*)), #predicate))
            };
            result.push(syn::parse_quote!(#[cfg(#guard)]));
        }
        if list.path.is_ident("cfg_attr") {
            let mut parts = list
                .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?
                .into_iter();
            if let Some(predicate) = parts.next() {
                predicates.push(quote!(#predicate));
                for inner in parts {
                    visit(&inner, predicates, result)?;
                }
                predicates.pop();
            }
        }
        Ok(())
    }

    let mut result = Vec::new();
    let mut predicates = Vec::new();
    for attr in attrs {
        visit(&attr.meta, &mut predicates, &mut result)?;
    }
    Ok(result)
}
