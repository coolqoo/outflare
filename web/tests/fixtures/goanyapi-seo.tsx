import { createRoot } from "react-dom/client";
import { Keywords } from "../../src/pages/Keywords";
import { SEO } from "../../src/pages/SEO";
import { ToastHost } from "../../src/ui";
import "../../src/index.css";

const Page = new URLSearchParams(location.search).has("tools") ? SEO : Keywords;
createRoot(document.getElementById("root")!).render(<><Page ws="ws" canManage go={() => {}} /><ToastHost /></>);
