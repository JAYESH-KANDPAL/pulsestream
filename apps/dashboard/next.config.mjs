/** @type {import('next').NextConfig} */
const isPages = process.env.NEXT_EXPORT === "true";

const nextConfig = {
  output: isPages ? "export" : "standalone",
  basePath: isPages ? "/pulsestream" : "",
  images: {
    unoptimized: true,
  },
};

export default nextConfig;
