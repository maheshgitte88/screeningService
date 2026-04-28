/**
 * Azure Path Resolver
 * Generates structured Azure blob key paths matching S3 architecture
 * 
 * Path structure: clientId/jobs/{jobId}/screenings/{screeningId}/...
 */

const { buildNameIdSegment } = require("./slugifyName");

/**
 * Resolves Azure blob key path based on provided context
 * @param {Object} context - Context object containing IDs and module type
 * @param {string} context.clientId - Client ID (required)
 * @param {string} context.moduleType - Module type: 'screening_submission' or 'screening_creation'
 * @param {string} context.jobId - Job ID (optional, required for structured paths)
 * @param {string} context.screeningId - Screening ID (optional, required for structured paths)
 * @param {string} context.candidateId - Candidate ID (optional, required for submissions)
 * @param {string} context.clientName - Client name (optional)
 * @param {string} context.jobName - Job title (optional)
 * @param {string} context.screeningName - Screening name (optional)
 * @param {string} filename - Filename to append to the path
 * @returns {string} Structured Azure blob key path
 */
function resolveAzurePath(context, filename) {
    const { clientId, moduleType, jobId, screeningId, candidateId, clientName, jobName, screeningName, candidateName } = context;

    // Validate clientId
    if (!clientId) {
        console.warn("Azure path resolution: clientId not provided, using flat structure");
        return filename || "";
    }
    console.log("context", context);

    // Base path starts with clientId
    const clientSegment = buildNameIdSegment(clientName, clientId);
    const basePath = `${clientSegment}/`;
    const jobSegment = buildNameIdSegment(jobName, jobId);
    const screeningSegment = buildNameIdSegment(screeningName, screeningId);
    const candidateSegment = buildNameIdSegment(candidateName, candidateId);

    console.log("clientSegment", clientSegment);
    console.log("jobSegment", jobSegment);
    console.log("screeningSegment", screeningSegment);
    console.log("candidateSegment", candidateSegment);

    try {
        switch (moduleType) {
            case "screening_submission":
                // Structure: clientId/jobs/{jobId}/screenings/{screeningId}/submissions/{candidateId}/
                if (!jobId || !screeningId || !candidateId) {
                    const missingFields = [];
                    if (!jobId) missingFields.push("jobId");
                    if (!screeningId) missingFields.push("screeningId");
                    if (!candidateId) missingFields.push("candidateId");
                    console.warn(
                        `Azure path resolution: ${missingFields.join(", ")} ${missingFields.length === 1 ? "is" : "are"} missing for screening_submission, using flat structure`
                    );
                    return filename || "";
                }
                const structuredPath = `${basePath}jobs/${jobSegment || jobId}/screenings/${screeningSegment || screeningId}/submissions/${candidateSegment || candidateId}/${filename || ""}`;
                console.log("✅ Azure path resolution: Generated structured path for screening_submission:", structuredPath);
                return structuredPath;

            case "screening_creation":
                // Structure: clientId/jobs/{jobId}/screenings/{screeningId}/creation/
                // If screeningId is missing (during creation), use: clientId/jobs/{jobId}/screenings/creation/
                if (!jobId) {
                    console.warn(
                        `Azure path resolution: jobId is missing for screening_creation, using flat structure`
                    );
                    return filename || "";
                }
                // If screeningId exists, use full path; otherwise use pending creation path
                if (screeningId) {
                    return `${basePath}jobs/${jobSegment || jobId}/screenings/${screeningSegment || screeningId}/creation/${filename || ""}`;
                } else {
                    // During creation, before screening is saved, use pending creation path
                    return `${basePath}jobs/${jobSegment || jobId}/screenings/creation/${filename || ""}`;
                }

            default:
                console.warn(
                    `Azure path resolution: Unknown moduleType '${moduleType}', using flat structure`
                );
                return filename || "";
        }
    } catch (error) {
        console.error("Azure path resolution error:", error.message);
        // Fallback to flat structure
        return filename || "";
    }
}

/**
 * Checks if a key is already structured (contains slashes indicating path structure)
 * @param {string} key - Azure blob key to check
 * @returns {boolean} True if key appears to be structured
 */
function isStructuredKey(key) {
    if (!key || typeof key !== "string") return false;
    // Structured keys contain multiple slashes (e.g., "clientId/jobs/jobId/...")
    const parts = key.split("/");
    return parts.length > 2;
}

module.exports = {
    resolveAzurePath,
    isStructuredKey,
};

