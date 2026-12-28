<?php
// Run by `python -m nexusflow.shop init` through WP-CLI. Repeating it changes nothing that is already set up.
defined( 'ABSPATH' ) || exit;
$secret = getenv( 'SHOP_WEBHOOK_SECRET' );
$port   = (int) getenv( 'SHOP_RECEIVER_PORT' );
$admin  = get_user_by( 'login', 'admin' );
wp_set_current_user( $admin->ID );

update_option( 'nexusflow_receiver_port', $port );
if ( ! get_option( 'nexusflow_ready' ) ) {
	foreach ( array(
		'woocommerce_coming_soon'             => 'no',
		'woocommerce_onboarding_profile'      => array( 'skipped' => true ),
		'woocommerce_task_list_hidden'        => 'yes',
		'woocommerce_allow_tracking'          => 'no',
		'woocommerce_currency'                => getenv( 'SHOP_CURRENCY' ),
		'woocommerce_enable_guest_checkout'   => 'yes',
		'woocommerce_cod_settings'            => array( 'enabled' => 'yes', 'title' => 'Cash on delivery', 'description' => 'Pay when it arrives. This is a test shop: nothing is sent.', 'enable_for_virtual' => 'yes', 'enable_for_methods' => array() ),
		'show_on_front'                       => 'page',
		'page_on_front'                       => wc_get_page_id( 'shop' ),
		'blogdescription'                     => 'Local test shop',
	) as $name => $value ) {
		update_option( $name, $value );
	}
	$zone = new WC_Shipping_Zone( 0 );  // everywhere
	$zone->add_shipping_method( 'free_shipping' );
	global $wp_rewrite;
	$wp_rewrite->set_permalink_structure( '/%postname%/' );
	flush_rewrite_rules();
}

// The simple products of the sample catalogue that comes with WooCommerce, without pictures (they would be
// downloaded), with 100 units of each in stock.
if ( ! wc_get_products( array( 'limit' => 1, 'return' => 'ids', 'status' => 'any' ) ) ) {
	$csv   = fopen( WC_ABSPATH . 'sample-data/sample_products.csv', 'r' );
	$heads = array_map( fn( $h ) => trim( $h, "\xEF\xBB\xBF\"" ), fgetcsv( $csv ) );
	while ( ( $row = fgetcsv( $csv ) ) !== false ) {
		$r = array_combine( $heads, array_pad( array_slice( $row, 0, count( $heads ) ), count( $heads ), '' ) );
		if ( $r['Type'] !== 'simple' || ! is_numeric( $r['Regular price'] ) ) {
			continue;
		}
		$product = new WC_Product_Simple();
		$product->set_name( $r['Name'] );
		$product->set_sku( $r['SKU'] );
		$product->set_regular_price( $r['Regular price'] );
		$product->set_sale_price( $r['Sale price'] );
		$product->set_description( $r['Description'] );
		$product->set_manage_stock( true );
		$product->set_stock_quantity( 100 );
		$names = array_map( 'trim', explode( '>', explode( ',', $r['Categories'] )[0] ) );
		$name  = end( $names );
		$term  = $name ? ( term_exists( $name, 'product_cat' ) ?: wp_insert_term( $name, 'product_cat' ) ) : null;
		if ( is_array( $term ) ) {
			$product->set_category_ids( array( (int) $term['term_id'] ) );
		}
		$product->save();
	}
}

$url   = "http://127.0.0.1:$port/api/v1/ingest/woocommerce";
$store = WC_Data_Store::load( 'webhook' );
$have  = array();
foreach ( $store->search_webhooks( array( 'limit' => 100 ) ) as $id ) {
	$hook = wc_get_webhook( $id );
	if ( strpos( $hook->get_name(), 'NexusFlow ' ) === 0 ) {
		$have[ $hook->get_topic() ] = $hook;
	}
}
foreach ( explode( ',', getenv( 'SHOP_TOPICS' ) ) as $topic ) {
	$hook = $have[ $topic ] ?? new WC_Webhook();
	$hook->set_name( "NexusFlow $topic" );
	$hook->set_user_id( $admin->ID );
	$hook->set_topic( $topic );
	$hook->set_secret( $secret );
	$hook->set_delivery_url( $url );
	$hook->set_api_version( 'wp_api_v3' );
	$hook->set_status( 'active' );  // WooCommerce switches a webhook off after repeated failures
	$hook->save();
}

$out = array( 'products' => count( wc_get_products( array( 'limit' => -1, 'return' => 'ids' ) ) ) );
global $wpdb;
$table = $wpdb->prefix . 'woocommerce_api_keys';
// The shop stores only a hash, so a lost key is replaced. A reinstalled shop does not know the old one.
if ( getenv( 'SHOP_NEW_KEY' ) === '1' || ! $wpdb->get_var( "SELECT COUNT(*) FROM $table WHERE description = 'NexusFlow'" ) ) {
	$wpdb->delete( $table, array( 'description' => 'NexusFlow' ) );
	$key  = 'ck_' . wc_rand_hash();
	$pass = 'cs_' . wc_rand_hash();
	$wpdb->insert( $table, array(
		'user_id' => $admin->ID, 'description' => 'NexusFlow', 'permissions' => 'read',
		'consumer_key' => wc_api_hash( $key ), 'consumer_secret' => $pass, 'truncated_key' => substr( $key, -7 ),
	) );
	$out += array( 'key' => $key, 'secret' => $pass );
}
update_option( 'nexusflow_ready', 1 );
echo "\nNEXUSFLOW:" . wp_json_encode( $out ) . "\n";
