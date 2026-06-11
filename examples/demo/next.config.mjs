/** @type {import('next').NextConfig} */
const nextConfig = {
  reactStrictMode: true,
  // Transpile the local SDK package (shipped as ESM + .ts sources).
  transpilePackages: ["@roomcast/client"],
};

export default nextConfig;
