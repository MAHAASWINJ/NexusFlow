<?php
/**
 * Plugin Name: NexusFlow local shop
 * Description: Lets the shop deliver its webhooks to NexusFlow on this machine, and sends no e-mail.
 */
defined( 'ABSPATH' ) || exit;

// WordPress refuses requests to the own machine. Allow exactly the webhook receiver.
function nexusflow_is_receiver( $url ) {
	return wp_parse_url( $url, PHP_URL_HOST ) === '127.0.0.1'
		&& (int) wp_parse_url( $url, PHP_URL_PORT ) === (int) get_option( 'nexusflow_receiver_port' );
}
add_filter( 'http_request_host_is_external', fn( $ok, $host, $url ) => $ok || nexusflow_is_receiver( $url ), 10, 3 );
add_filter(
	'http_allowed_safe_ports',
	fn( $ports, $host, $url ) => nexusflow_is_receiver( $url ) ? array_merge( $ports, array( (int) get_option( 'nexusflow_receiver_port' ) ) ) : $ports,
	10,
	3
);
// Deliver at the end of the request that caused the event, instead of waiting for a background job.
add_filter( 'woocommerce_webhook_deliver_async', '__return_false' );
// A checkout request loads only the storefront's API. The webhook built in it needs the one that describes orders.
add_filter( 'wc_rest_should_load_namespace', fn( $load, $ns ) => $load || trailingslashit( $ns ) === 'wc/v3/', 10, 2 );
add_filter( 'pre_wp_mail', '__return_true' );  // reported as sent, but nothing leaves the machine
