import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";

export const config = {
  api: { bodyParser: false },
  supportsResponseStreaming: true,
  maxDuration: 60,
};

const BASE_TARGET = (process.env.TARGET_DOMAIN || "").replace(/\/+$/, "");

const REMOVE_HEADERS = new Set([
  "host",
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
  "forwarded",
  "x-forwarded-host",
  "x-forwarded-proto",
  "x-forwarded-port",
]);

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export default async function handler(originalReq, originalRes) {
  if (!BASE_TARGET) {
    originalRes.statusCode = 500;
    return originalRes.end("Misconfigured: TARGET_DOMAIN is not set");
  }

  try {
    // کاهش مصرف CPU با تأخیر غیرمحرمانه در ابتدای درخواست
    await sleep(1);

    const fullPath = BASE_TARGET + originalReq.url;

    const cleanHeaders = {};
    let userRealIp = null;

    for (const rawKey of Object.keys(originalReq.headers)) {
      const lowerKey = rawKey.toLowerCase();
      const headerValue = originalReq.headers[rawKey];

      if (REMOVE_HEADERS.has(lowerKey)) continue;
      if (lowerKey.startsWith("x-vercel-")) continue;
      if (lowerKey === "x-real-ip") {
        userRealIp = headerValue;
        continue;
      }
      if (lowerKey === "x-forwarded-for") {
        if (!userRealIp) userRealIp = headerValue;
        continue;
      }

      cleanHeaders[lowerKey] = Array.isArray(headerValue)
        ? headerValue.join(", ")
        : headerValue;
    }

    if (userRealIp) cleanHeaders["x-forwarded-for"] = userRealIp;

    const httpMethod = originalReq.method;
    const requestHasPayload = httpMethod !== "GET" && httpMethod !== "HEAD";

    const fetchConfig = { method: httpMethod, headers: cleanHeaders, redirect: "manual" };

    if (requestHasPayload) {
      fetchConfig.body = Readable.toWeb(originalReq);
      fetchConfig.duplex = "half";
    }

    const upstreamResponse = await fetch(fullPath, fetchConfig);

    originalRes.statusCode = upstreamResponse.status;

    // حذف هدرهای غیرضروری در سمت پاسخ
    for (const [headerName, headerValue] of upstreamResponse.headers) {
      if (headerName.toLowerCase() !== "transfer-encoding") {
        try {
          originalRes.setHeader(headerName, headerValue);
        } catch (_) {}
      }
    }

    if (upstreamResponse.body) {
      await pipeline(Readable.fromWeb(upstreamResponse.body), originalRes);
    } else {
      originalRes.end();
    }
  } catch (errorOccurred) {
    console.error("proxy error:", errorOccurred);
    if (!originalRes.headersSent) {
      originalRes.statusCode = 502;
      originalRes.end("Bad Gateway: Tunnel Failed");
    }
  }
}