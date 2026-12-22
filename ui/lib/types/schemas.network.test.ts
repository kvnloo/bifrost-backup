import { describe, expect, it } from "vitest";
import { invalidForwardHeader, networkConfigSchema, networkFormConfigSchema, parseForwardHeaders } from "./schemas";
import { NetworkConfigSchema } from "../schemas/providerForm";

const base = { default_request_timeout_in_seconds: 30, max_retries: 0, retry_backoff_initial: 500, retry_backoff_max: 5000 };

describe("network_config.forward_headers", () => {
	it("splits, trims, lowercases and drops empty entries", () => {
		expect(parseForwardHeaders(" X-Team-Id, ,x-tenant-* ,")).toEqual(["x-team-id", "x-tenant-*"]);
		expect(parseForwardHeaders(undefined)).toEqual([]);
	});

	it("refuses what the gateway refuses", () => {
		for (const name of [
			"*",
			"authorization",
			"api-key",
			"cookie",
			"x-bf-vk",
			"x-bf-*",
			"x-*-id",
			"bad name",
			"x:y",
			"content-type",
			"Content-Encoding",
			"accept-encoding",
			"accept",
			"expect",
			"range",
		]) {
			expect(invalidForwardHeader(parseForwardHeaders(name)), name).toBeDefined();
		}
	});

	it("accepts exact names and trailing prefixes, including ones a credential would match", () => {
		expect(invalidForwardHeader(["x-team-id", "x-tenant-*", "auth*", "x-*", "openai-project"])).toBeUndefined();
	});

	it("reports an inline error on the field and passes an empty input", () => {
		const bad = networkFormConfigSchema.safeParse({ ...base, forward_headers: "x-team-id, authorization" });
		expect(bad.success).toBe(false);
		expect(bad.error?.issues[0].path).toEqual(["forward_headers"]);
		expect(networkFormConfigSchema.safeParse({ ...base, forward_headers: "" }).success).toBe(true);
		expect(networkFormConfigSchema.safeParse({ ...base }).success).toBe(true);
	});

	it("keeps forward_headers when a saved provider config is parsed", () => {
		const saved = { ...base, forward_headers: ["x-team-id", "x-tenant-*"] };
		expect(networkConfigSchema.parse(saved).forward_headers).toEqual(["x-team-id", "x-tenant-*"]);
		expect(NetworkConfigSchema.parse(saved).forward_headers).toEqual(["x-team-id", "x-tenant-*"]);
		expect(networkConfigSchema.parse(base).forward_headers).toBeUndefined();
	});
});