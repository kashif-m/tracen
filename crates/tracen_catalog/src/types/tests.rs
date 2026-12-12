use crate::types;

#[test]
fn catalog_id_creation() {
    let id = types::CatalogId::new("test_entry");
    assert_eq!(id.as_str(), "test_entry");
}

#[test]
fn catalog_id_from_slug() {
    let id = types::CatalogId::from_slug("Test Entry");
    assert_eq!(id.as_str(), "test_entry");
}

#[test]
fn version_parsing() {
    let v = types::CatalogVersion::parse("1.2.3").unwrap();
    assert_eq!(v.major, 1);
    assert_eq!(v.minor, 2);
    assert_eq!(v.patch, 3);
}

#[test]
fn version_compatibility() {
    let v1 = types::CatalogVersion::new(1, 0, 0);
    let v2 = types::CatalogVersion::new(1, 5, 0);
    let v3 = types::CatalogVersion::new(2, 0, 0);

    assert!(v1.is_compatible_with(&v2));
    assert!(v2.is_compatible_with(&v1));
    assert!(!v1.is_compatible_with(&v3));
}

#[test]
fn catalog_entry_builder() {
    let entry = types::CatalogEntry::new(
        types::CatalogId::new("item_alpha"),
        "Item Alpha",
        "item_alpha",
    )
    .with_attribute("group_key", "segment_a")
    .with_tags(vec!["tag_a".to_string(), "tag_b".to_string()]);

    assert_eq!(entry.display_name, "Item Alpha");
    assert_eq!(entry.get_attribute("group_key").unwrap(), "segment_a");
    assert!(entry.has_tag("tag_a"));
}

#[test]
fn catalog_operations() {
    let mut catalog = types::Catalog::new("domain_a");

    let entry1 = types::CatalogEntry::new(types::CatalogId::new("item1"), "Item 1", "item1");

    let entry2 = types::CatalogEntry::new(types::CatalogId::new("item2"), "Item 2", "item2")
        .with_tags(vec!["tag1".to_string()]);

    catalog.add_entry(entry1);
    catalog.add_entry(entry2);

    assert_eq!(catalog.len(), 2);
    assert!(catalog.get(&types::CatalogId::new("item1")).is_some());

    let tagged = catalog.find_by_tag("tag1");
    assert_eq!(tagged.len(), 1);
}
