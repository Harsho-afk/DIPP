const brokerStatusEl = document.getElementById("brokerStatus");
const workerCountEl = document.getElementById("workerCount");
const currentJobStatusEl = document.getElementById("currentJobStatus");
const workerListEl = document.getElementById("workerList");

const fileInput = document.getElementById("file");
const processBtn = document.getElementById("processBtn");
const downloadResultBtn = document.getElementById("downloadResultBtn");

const previewCard = document.getElementById("previewCard");
const previewImg = document.getElementById("previewImg");

const transformSelect = document.getElementById("transform");
const transformControls = document.getElementById("transformControls");

const tileSizeInput = document.getElementById("tileSize");

const statusCard = document.getElementById("statusCard");
const resultCard = document.getElementById("resultCard");

const jobStatusEl = document.getElementById("jobStatus");
const progressEl = document.getElementById("progress");
const tilesEl = document.getElementById("tiles");
const progressBar = document.getElementById("progressBar");
const statusMsg = document.getElementById("statusMsg");
const imageSizeEl = document.getElementById("imageSize");
const tileInfoEl = document.getElementById("tileInfo");
const resultImg = document.getElementById("resultImg");

let currentJobId = null;
let imageWidth = null;
let imageHeight = null;
let lastUploadedFile = null;
let transformParams = {};

function validateInputs() {
    const size = parseInt(tileSizeInput.value);
    const minSize = 256;
    const maxSize =
        imageWidth && imageHeight ? Math.min(imageWidth, imageHeight) : 2048;

    let errorMsg = "";
    if (isNaN(size)) {
        errorMsg = "Please enter a valid tile size.";
    } else if (size < minSize) {
        errorMsg = `Tile size must be ≥ ${minSize}px.`;
    } else if (size > maxSize) {
        errorMsg = `Tile size must be ≤ ${maxSize}px (image limit).`;
    }

    const errorEl = document.getElementById("tilingError");
    if (errorMsg) {
        errorEl.style.display = "block";
        errorEl.textContent = errorMsg;
        processBtn.disabled = true;
        tileSizeInput.style.borderColor = "var(--error)";
    } else {
        errorEl.style.display = "none";
        processBtn.disabled = false;
        tileSizeInput.style.borderColor = "var(--border)";
    }

    return !errorMsg;
}

tileSizeInput.addEventListener("input", validateInputs);

fileInput.addEventListener("change", async (e) => {
    resultCard.style.display = "none";
    const file = e.target.files[0];
    if (!file) return;

    previewImg.src = URL.createObjectURL(file);
    previewCard.style.display = "block";

    const img = new Image();
    img.src = URL.createObjectURL(file);
    await img.decode();
    imageWidth = img.width;
    imageHeight = img.height;

    document.getElementById("previewSizeInfo")?.remove();
    const sizeEl = document.createElement("div");
    sizeEl.id = "previewSizeInfo";
    sizeEl.textContent = `Image Size: ${imageWidth} × ${imageHeight}px`;
    sizeEl.style = "color:#8b949e;font-size:0.9rem;margin-top:0.5rem;";
    previewCard.appendChild(sizeEl);

    lastUploadedFile = file;
    validateInputs();
});

transformSelect.addEventListener("change", () => {
    const t = transformSelect.value;
    transformControls.innerHTML = "";
    transformParams = {};

    const addSlider = (
        label,
        id,
        min,
        max,
        step,
        value,
        key,
        isFloat = false
    ) => {
        transformControls.innerHTML += `
      <div style="margin-top:0.5rem;">
        <label>${label}: <span id="${id}Val">${value}</span></label>
        <input type="range" id="${id}" min="${min}" max="${max}" step="${step}" value="${value}" style="width:100%;">
      </div>
    `;
        const slider = document.getElementById(id);
        slider.oninput = (e) => {
            document.getElementById(`${id}Val`).innerText = e.target.value;
            transformParams[key] = isFloat
                ? parseFloat(e.target.value)
                : parseInt(e.target.value);
        };
    };

    switch (t) {
        case "brightness":
            addSlider(
                "Brightness",
                "brightnessSlider",
                0.5,
                2.0,
                0.1,
                1.3,
                "factor",
                true
            );
            break;
        case "contrast":
            addSlider(
                "Contrast",
                "contrastSlider",
                1.0,
                5.0,
                0.1,
                3.0,
                "clipLimit",
                true
            );
            break;
        case "blur":
            addSlider("Blur Kernel", "blurSlider", 3, 51, 2, 11, "kernel");
            break;
        case "edge":
            addSlider("Low Threshold", "edgeLow", 0, 200, 5, 100, "low");
            addSlider("High Threshold", "edgeHigh", 100, 400, 5, 200, "high");
            break;
        case "sharpen":
            addSlider(
                "Sharpness",
                "sharpenSlider",
                1,
                5,
                0.1,
                1,
                "strength",
                true
            );
            break;
        case "emboss":
            addSlider(
                "Emboss Intensity",
                "embossIntensity",
                0.5,
                3.0,
                0.1,
                1.0,
                "intensity",
                true
            );
            break;
        case "sepia":
            addSlider(
                "Sepia Strength",
                "sepiaStrength",
                0.2,
                2.0,
                0.1,
                1.0,
                "strength",
                true
            );
            break;
        case "cartoonify":
            addSlider(
                "Edge Block Size",
                "cartoonBlock",
                3,
                15,
                2,
                9,
                "blockSize"
            );
            addSlider(
                "Bilateral Filter",
                "cartoonSmooth",
                50,
                500,
                10,
                300,
                "smooth"
            );
            break;
        case "vintage":
            addSlider(
                "Vignette Strength",
                "vintageStrength",
                0.2,
                2.0,
                0.1,
                1.0,
                "strength",
                true
            );
            break;
        case "posterize":
            addSlider("Color Levels", "posterizeLevels", 2, 16, 1, 8, "levels");
            break;
        default:
            transformControls.innerHTML = `<p style="color:#8b949e;font-size:0.9rem;">No adjustable parameters for this transformation.</p>`;
    }
});

processBtn.addEventListener("click", async () => {
    const file = fileInput.files[0] || lastUploadedFile;
    if (!file) return alert("Please upload an image first.");
    if (!validateInputs())
        return alert("Fix invalid tile size before continuing.");

    const formData = new FormData();
    formData.append("file", file);
    formData.append("transform", transformSelect.value);
    formData.append("transform_params", JSON.stringify(transformParams));
    formData.append("tile_size", tileSizeInput.value);

    processBtn.disabled = true;
    statusMsg.textContent = "Uploading and processing image...";
    resultCard.style.display = "none";

    try {
        const res = await fetch("/upload", { method: "POST", body: formData });
        const data = await res.json();

        if (data.job_id) {
            currentJobId = data.job_id;
            statusCard.style.display = "block";
            const transformName = transformSelect.selectedOptions[0].text;
            statusMsg.textContent = `Processing started using: ${transformName}`;
            tileInfoEl.textContent = `Tile Size: ${data.tile_size}px`;
            updateJobStatus();
        } else {
            throw new Error(data.error || "Unknown error");
        }
    } catch (err) {
        alert("Processing failed: " + err.message);
        processBtn.disabled = false;
    }
});

async function updateJobStatus() {
    if (!currentJobId) return;
    try {
        const res = await fetch(`/status/${currentJobId}`);
        const data = await res.json();
        const job = data.job || {};
        const done = data.tiles_completed || 0;
        const total = parseInt(job.total_tiles || 1);
        const percent = Math.floor((done / total) * 100);

        jobStatusEl.textContent = job.status || "Unknown";
        tilesEl.textContent = `${done}/${total}`;
        progressEl.textContent = `${percent}%`;
        progressBar.style.width = `${percent}%`;

        const width = job.width || "-";
        const height = job.height || "-";
        imageSizeEl.textContent = `${width} × ${height}px`;

        if (job.status === "completed" && job.result_path) {
            statusMsg.textContent = "Job completed successfully!";
            resultCard.style.display = "block";
            resultImg.src = `/result/${currentJobId}?t=${Date.now()}`;
            processBtn.disabled = false;
            downloadResultBtn.disabled = false;
        } else {
            setTimeout(updateJobStatus, 2000);
        }
    } catch (err) {
        console.error("Status update failed:", err);
        setTimeout(updateJobStatus, 3000);
    }
}

async function updateSystemStatus() {
    try {
        const [brokerRes, workersRes] = await Promise.all([
            fetch("/broker_status"),
            fetch("/workers"),
        ]);
        const broker = await brokerRes.json();
        const workers = (await workersRes.json()).workers || {};

        brokerStatusEl.textContent =
            broker.status === "online" ? "Online" : "Offline";
        brokerStatusEl.style.color =
            broker.status === "online" ? "#3fb950" : "#f85149";

        const workerEntries = Object.entries(workers);
        workerCountEl.textContent = workerEntries.length;

        if (!workerEntries.length) {
            workerListEl.innerHTML = `<div class="status">No active workers detected</div>`;
        } else {
            workerListEl.innerHTML = workerEntries
                .map(([id, infoStr]) => {
                    const info =
                        typeof infoStr === "string"
                            ? JSON.parse(infoStr)
                            : infoStr;
                    const ts = info.ts || Date.now() / 1000;
                    const lastSeen = new Date(ts * 1000).toLocaleTimeString();
                    return `
            <div style="display:flex;justify-content:space-between;padding:0.4rem 0;border-bottom:1px solid #30363d;">
              <div><strong>${id}</strong></div>
              <div style="font-size:0.8rem;color:#8b949e;">Last seen: ${lastSeen}</div>
            </div>`;
                })
                .join("");
        }
    } catch (err) {
        console.error("System status update failed:", err);
    } finally {
        setTimeout(updateSystemStatus, 3000);
    }
}

downloadResultBtn.addEventListener("click", () => {
    if (!currentJobId) return alert("No processed image available yet.");
    const url = `/result/${currentJobId}?t=${Date.now()}`;
    const link = document.createElement("a");
    link.href = url;
    link.download = "processed.jpg";
    link.click();
});

updateSystemStatus();
