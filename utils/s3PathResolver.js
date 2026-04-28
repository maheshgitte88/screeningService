/**
 * S3 Path Resolver Utility
 * Centralized utility for generating structured S3 paths following the architecture:
 * - All paths start with clientId/
 * - Uses IDs (not names) for jobId, screeningId, assessmentId, candidateId, interviewId
 * - Separates creation, submissions, and additional_data
 */

const { buildNameIdSegment } = require("./slugifyName");

class S3PathResolver {
    /**
     * Resolves S3 path based on context
     * @param {Object} context - Context object containing path parameters
     * @param {string} context.clientId - Required: Client ID
     * @param {string} context.moduleType - Required: Type of module (profile_photo, resume, etc.)
     * @param {string} [context.jobId] - Optional: Job ID
     * @param {string} [context.screeningId] - Optional: Screening ID
     * @param {string} [context.candidateId] - Optional: Candidate ID
     * @param {string} [context.legacyModule] - Optional: Legacy module string for backward compatibility
     * @param {string} [context.clientName] - Optional: Client name
     * @param {string} [context.jobName] - Optional: Job name
     * @param {string} [context.screeningName] - Optional: Screening name
     * @param {string} [context.candidateName] - Optional: Candidate name
     * @returns {string} Resolved S3 path prefix
     */
    resolveS3Path(context) {
        const { clientId, moduleType, legacyModule } = context;

        // Always try to get clientId - it should always exist
        let resolvedClientId = clientId;

        // If clientId not provided, try to parse from legacy module string
        if (!resolvedClientId && legacyModule) {
            const parsed = this.parseLegacyModule(legacyModule);
            if (parsed.clientId) {
                resolvedClientId = parsed.clientId;
            }
        }

        // If still no clientId, try to extract from module string pattern
        if (!resolvedClientId && legacyModule) {
            const clientIdMatch = legacyModule.match(/^([^/]+)\//);
            if (clientIdMatch && clientIdMatch[1] !== "clientId") {
                resolvedClientId = clientIdMatch[1];
            }
        }

        // If legacy module is provided, try to extract context from it
        if (legacyModule && !moduleType) {
            const parsed = this.parseLegacyModule(legacyModule);
            return this.buildPath({
                ...context,
                ...parsed,
                clientId: resolvedClientId || parsed.clientId || clientId,
                legacyModule
            });
        }

        // Ensure clientId is always set
        if (!resolvedClientId) {
            throw new Error("clientId is required for S3 path resolution");
        }

        return this.buildPath({ ...context, clientId: resolvedClientId, legacyModule });
    }

    /**
     * Builds the S3 path based on module type and context
     * @private
     */
    buildPath({ clientId, moduleType, jobId, screeningId, candidateId, legacyModule, clientName, jobName, screeningName, candidateName }) {
        // Ensure clientId is at the start
        if (!clientId) {
            throw new Error("clientId is required");
        }

        const clientSegment = buildNameIdSegment(clientName, clientId);
        const basePath = `${clientSegment}/`;
        const jobSegment = buildNameIdSegment(jobName, jobId);
        const screeningSegment = buildNameIdSegment(screeningName, screeningId);
        const candidateSegment = buildNameIdSegment(candidateName, candidateId);

        switch (moduleType) {
            case "screening_creation":
                if (!jobId || !screeningId) {
                    throw new Error("jobId and screeningId are required for screening_creation");
                }
                return `${basePath}jobs/${jobSegment || jobId}/screenings/${screeningSegment || screeningId}/creation/`;

            case "screening_submission":
                if (!jobId || !screeningId || !candidateId) {
                    throw new Error("jobId, screeningId, and candidateId are required for screening_submission");
                }
                return `${basePath}jobs/${jobSegment || jobId}/screenings/${screeningSegment || screeningId}/submissions/${candidateSegment || candidateId}/`;

            default:
                // Fallback: if moduleType is not recognized, try to use it as-is (backward compatibility)
                if (moduleType && moduleType.includes("/")) {
                    // If it looks like a path, ensure it starts with clientId/
                    return moduleType.startsWith(`${clientId}/`) ? `${moduleType}/` : `${basePath}${moduleType}/`;
                }
                throw new Error(`Unknown moduleType: ${moduleType}`);
        }
    }

    /**
     * Parses legacy module strings to extract context
     * Handles patterns like "clientId/job_title_jobId/assessments/name_assessmentId/submission"
     * @private
     */
    parseLegacyModule(legacyModule) {
        if (!legacyModule || typeof legacyModule !== "string") {
            return {};
        }

        const result = {};

        // Extract clientId if present
        const clientIdMatch = legacyModule.match(/^([^/]+)\//);
        if (clientIdMatch) {
            result.clientId = clientIdMatch[1];
        }

        // Determine module type from path structure
        if (legacyModule.includes("/screenings/") && legacyModule.includes("/creation/")) {
            result.moduleType = "screening_creation";
            const screeningMatch = legacyModule.match(/screenings\/([^/]+)\/creation/);
            if (screeningMatch) {
                result.screeningId = screeningMatch[1];
            }
            const jobIdMatch = legacyModule.match(/jobs\/([^/]+)\/screenings/);
            if (jobIdMatch) {
                result.jobId = jobIdMatch[1];
            }
        } else if (legacyModule.includes("/screenings/") && legacyModule.includes("/submissions/")) {
            result.moduleType = "screening_submission";
            const candidateMatch = legacyModule.match(/submissions\/([^/]+)/);
            if (candidateMatch) {
                result.candidateId = candidateMatch[1];
            }
            const screeningMatch = legacyModule.match(/screenings\/([^/]+)\/submissions/);
            if (screeningMatch) {
                result.screeningId = screeningMatch[1];
            }
            const jobIdMatch = legacyModule.match(/jobs\/([^/]+)\/screenings/);
            if (jobIdMatch) {
                result.jobId = jobIdMatch[1];
            }
        } else if (legacyModule.includes("candidateScreeningWebCamSnapShots") || legacyModule.includes("candidateScreeningScreenSnapShots")) {
            result.moduleType = "screening_submission";
        } else if (legacyModule.includes("screeningProfilePhoto")) {
            result.moduleType = "screening_submission";
        }

        return result;
    }

    /**
     * Infers module type from legacy module string
     * @param {string} legacyModule - Legacy module string
     * @returns {string} Inferred module type
     */
    inferModuleType(legacyModule) {
        const parsed = this.parseLegacyModule(legacyModule);
        return parsed.moduleType || "additional_data";
    }
}

module.exports = new S3PathResolver();

