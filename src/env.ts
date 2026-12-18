export interface Env {
	/** PEM certificate chain for the Spectrum hostname (secret). Required for QUIC. */
	TLS_CERT?: string;
	/** PEM private key (secret). Required for QUIC. */
	TLS_KEY?: string;
	/**
	 * Alt-Svc value advertised on plain HTTP responses so browsers discover
	 * the QUIC endpoint, e.g. `h3="quic.example.com:443"; ma=86400`.
	 */
	ALT_SVC?: string;
}
