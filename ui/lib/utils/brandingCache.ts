import { IS_ENTERPRISE } from "@/lib/constants/config";
import { withBasePath } from "@/lib/utils/basePath";
import { getApiBaseUrl } from "@/lib/utils/port";

/**
 * Custom branding state returned by GET /api/branding (enterprise builds).
 * Kept in a store-free module so pre-store surfaces (login pending screen,
 * version-skew updating screen) can read the cached state without pulling
 * Redux or RTK Query into the entry bundle.
 */
export interface BrandingState {
	/** True when at least one slot is overridden. */
	enabled: boolean;
	has_logo: boolean;
	has_icon: boolean;
	/** Content-versioned; empty when the slot uses the Bifrost default. */
	logo_url?: string;
	icon_url?: string;
	updated_at?: string;
}

export interface BrandingAssets {
	/** Wordmark for the expanded sidebar and the login screen. */
	logoSrc: string;
	/** Square mark for the collapsed sidebar. */
	iconSrc: string;
	/** True when a custom logo or icon is in use. Surfaces that hardcode
	 * "Bifrost" as alt text or a product name should fall back to a neutral
	 * label when this is set. */
	isCustom: boolean;
	/** Alt text: the customer's logo is not the Bifrost logo, and labelling it
	 * as such would be wrong on a custom branding deployment. */
	logoAlt: string;
}

/**
 * Resolves a branding asset URL returned by the API against the current API
 * base. The server returns paths rooted at /api; behind a server.base_path the
 * browser must request them under that prefix, so the resolved base replaces the
 * leading /api. In development the Vite dev server proxies /api to the gateway.
 */
export function resolveBrandingAssetUrl(url: string | undefined): string {
	if (!url) return "";
	const apiBase = getApiBaseUrl();
	return url.startsWith("/api/") ? `${apiBase}${url.slice("/api".length)}` : url;
}

const CACHE_KEY = "bifrost-branding";

/** Read once per page load and kept in sync by useBranding, so every
 * consumer agrees and repeat renders do not re-parse the entry. */
let cachedBranding: BrandingState | null | undefined;

function isOptionalString(value: unknown): boolean {
	return value === undefined || value === null || typeof value === "string";
}

function isBrandingState(value: unknown): value is BrandingState {
	if (!value || typeof value !== "object") return false;
	const state = value as Record<string, unknown>;
	return (
		typeof state.enabled === "boolean" &&
		typeof state.has_logo === "boolean" &&
		typeof state.has_icon === "boolean" &&
		isOptionalString(state.logo_url) &&
		isOptionalString(state.icon_url) &&
		isOptionalString(state.updated_at)
	);
}

export function readCachedBranding(): BrandingState | undefined {
	if (cachedBranding === undefined) {
		cachedBranding = null;
		try {
			const raw = localStorage.getItem(CACHE_KEY);
			// Guard against a hand-edited or older-shaped entry: a bad parse must
			// fall back to the defaults, not render undefined URLs.
			const parsed: unknown = raw ? JSON.parse(raw) : null;
			if (isBrandingState(parsed)) {
				cachedBranding = parsed;
			}
		} catch {
			// localStorage unavailable (privacy mode) or unparseable — no cache.
		}
	}
	return cachedBranding ?? undefined;
}

export function writeCachedBranding(state: BrandingState) {
	// Nothing to restore on a deployment with no branding, and the entry has to
	// be dropped on reset or the defaults would never come back.
	cachedBranding = state.enabled ? state : null;
	try {
		if (cachedBranding) {
			localStorage.setItem(CACHE_KEY, JSON.stringify(cachedBranding));
		} else {
			localStorage.removeItem(CACHE_KEY);
		}
	} catch {
		// localStorage unavailable — branding just won't paint early next load.
	}
}

/**
 * Resolves which logo and icon to render.
 *
 * Each slot falls back independently: a deployment that uploaded only a logo
 * keeps the default Bifrost icon. Custom assets are theme-agnostic — a single
 * upload serves both light and dark — so `isDark` only selects between the two
 * bundled defaults.
 */
export function toBrandingAssets(branding: BrandingState | undefined, isDark: boolean): BrandingAssets {
	const hasLogo = Boolean(branding?.has_logo && branding.logo_url);
	const hasIcon = Boolean(branding?.has_icon && branding.icon_url);

	return {
		logoSrc: hasLogo
			? resolveBrandingAssetUrl(branding!.logo_url)
			: withBasePath(isDark ? "/bifrost-logo-dark.webp" : "/bifrost-logo.webp"),
		iconSrc: hasIcon
			? resolveBrandingAssetUrl(branding!.icon_url)
			: withBasePath(isDark ? "/bifrost-icon-dark.webp" : "/bifrost-icon.webp"),
		isCustom: Boolean(branding?.enabled),
		logoAlt: branding?.enabled ? "" : "Bifrost",
	};
}

/**
 * Branding for surfaces that render outside <ReduxProvider> — the version-skew
 * updating screen and the login pending card. Reads the last known state from
 * localStorage and falls back to the bundled defaults when nothing is cached.
 */
export function getCachedBrandingAssets(isDark: boolean): BrandingAssets {
	return toBrandingAssets(IS_ENTERPRISE ? readCachedBranding() : undefined, isDark);
}